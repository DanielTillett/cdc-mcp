import assert from 'node:assert/strict';
import { after, before, test } from 'node:test';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js';
const tool = 'cdc_health_data';
const client = new Client({ name: 'test', version: '1' });
before(async () => {
  await client.connect(
    new StdioClientTransport({
      command: process.execPath,
      args: ['--import', './fixtures/api.js', 'build/index.js'],
    }),
  );
  const { tools } = await client.listTools();
  assert.equal(tools.length, 1);
  assert.equal(tools[0].name, tool);
  assert.equal(tools[0].inputSchema.properties.method.enum.length, 18);
});
after(() => client.close());
async function call(method, args = {}) {
  const result = await client.callTool({
    name: tool,
    arguments: { method, ...args },
  });
  const text = result.content[0].text;
  if (result.isError) throw new Error(text);
  return JSON.parse(text);
}
test('rejects unknown operations and fields', async () => {
  await assert.rejects(call('unknown'));
  await assert.rejects(call('list_datasets', { unsupported: true }));
});

test('PLACES release and quoted location match the query', async () => {
  const {
    data: [row],
  } = await call('get_places_data', {
    year: '2024',
    geography_level: 'county',
    location: "O'Brien",
    state: 'ia',
  });
  assert.match(row.url, /fu4u-a9bh/);
  assert.match(row.$where, /O''Brien/);
  assert.match(row.$where, /stateabbr='IA'/);
});
test('BRFSS subset filters survive a generic query', async () => {
  const {
    data: [row],
  } = await call('search_dataset', {
    dataset_name: 'brfss_diabetes',
    where_clause: "locationabbr='CA'",
  });
  assert.match(row.url, /dttw-5yxu/);
  assert.match(row.$where, /Diabetes.*CA/);
});
test('birth rates use natality fields', async () => {
  const {
    data: [row],
  } = await call('get_birth_statistics', {
    year: '2024',
    indicator: 'birth_rate',
  });
  assert.match(row.$where, /year_and_quarter.*Birth Rates/);
});
test('rejects malformed responses, years and unsupported geography', async () => {
  await assert.rejects(
    call('search_dataset', { dataset_name: 'bad0-data' }),
    /Invalid CDC/,
  );
  await assert.rejects(call('get_places_data', { year: '2024x' }));
  await assert.rejects(
    call('get_places_data', { geography_level: 'zcta', state: 'CA' }),
  );
  await assert.rejects(call('get_birth_statistics', { state: 'CA' }));
});

test('uses full state names where required and excludes BRFSS medians', async () => {
  const vaccination = await call('get_vaccination_coverage', {
    age_group: 'teen',
    state: 'NY',
  });
  assert.match(vaccination.data[0].$where, /New York/);
  const obesity = await call('get_brfss_data', {
    dataset_type: 'obesity_state',
  });
  assert.match(obesity.data[0].$where, /NOT IN .*US.*UW/);
  await assert.rejects(
    call('get_overdose_surveillance', { state: 'CA', drug_type: 'fentanyl' }),
    /regions only/,
  );
});

test('rejects rows with neither a measure nor a location in named datasets', async () => {
  await assert.rejects(call('get_places_data', { state: 'ZZ' }), /Missing PLACES/);
  await assert.rejects(call('get_brfss_data', {
    dataset_type: 'obesity_state', state: 'ZZ',
  }), /Missing BRFSS/);
});
