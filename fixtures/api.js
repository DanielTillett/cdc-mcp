import axios from 'axios';
axios.defaults.adapter = async (config) => ({
  data: config.url.includes('bad0-data')
    ? {}
    : config.params?.$where?.includes("'ZZ'")
      ? [{ unrelated: true }]
      : [{ measureid: 'EXAMPLE', locationid: '01', url: config.url, ...config.params }],
  status: 200,
  config,
});
