import { calls, callSignal } from './call-scope.js';
/**
 * CDC SODA API Client
 * Handles interactions with CDC's Socrata Open Data API (SODA) for public health data.
 */

import { setTimeout as wait } from 'node:timers/promises';
import axios, { AxiosInstance } from 'axios';

import {
  CDC_BASE_URL,
  CHRONICDATA_BASE_URL,
  DATASETS,
  DATASET_DESCRIPTIONS,
  REQUEST_DELAY_MS,
  DatasetName,
} from './constants.js';
import {
  CDCResponse,
  PlacesDataRequest,
  BRFSSDataRequest,
  SearchDatasetRequest,
} from './types.js';

// Leave time for the MCP caller to receive a structured error after a stall.
const LOOKUP_TIMEOUT_MS = 115000;
const states: Record<string, string> = {
  AL: 'Alabama',
  AK: 'Alaska',
  AZ: 'Arizona',
  AR: 'Arkansas',
  CA: 'California',
  CO: 'Colorado',
  CT: 'Connecticut',
  DE: 'Delaware',
  DC: 'District of Columbia',
  FL: 'Florida',
  GA: 'Georgia',
  HI: 'Hawaii',
  ID: 'Idaho',
  IL: 'Illinois',
  IN: 'Indiana',
  IA: 'Iowa',
  KS: 'Kansas',
  KY: 'Kentucky',
  LA: 'Louisiana',
  ME: 'Maine',
  MD: 'Maryland',
  MA: 'Massachusetts',
  MI: 'Michigan',
  MN: 'Minnesota',
  MS: 'Mississippi',
  MO: 'Missouri',
  MT: 'Montana',
  NE: 'Nebraska',
  NV: 'Nevada',
  NH: 'New Hampshire',
  NJ: 'New Jersey',
  NM: 'New Mexico',
  NY: 'New York',
  NC: 'North Carolina',
  ND: 'North Dakota',
  OH: 'Ohio',
  OK: 'Oklahoma',
  OR: 'Oregon',
  PA: 'Pennsylvania',
  RI: 'Rhode Island',
  SC: 'South Carolina',
  SD: 'South Dakota',
  TN: 'Tennessee',
  TX: 'Texas',
  UT: 'Utah',
  VT: 'Vermont',
  VA: 'Virginia',
  WA: 'Washington',
  WV: 'West Virginia',
  WI: 'Wisconsin',
  WY: 'Wyoming',
};
function retryDelay(header: unknown): number {
  const value = String(header ?? '').trim();
  if (/^\d+$/.test(value)) return Number(value) * 1000;
  const date = Date.parse(value);
  return Number.isFinite(date) ? Math.max(0, date - Date.now()) : 0;
}

function stateName(state: string) {
  return states[state.toUpperCase()] ?? state;
}
function literal(value: string) {
  return value.replaceAll("'", "''");
}
const brfssFilters: Record<string, string> = {
  brfss_obesity_national:
    "topic='BMI Categories' AND response LIKE 'Obese%' AND locationabbr='US'",
  brfss_obesity_state:
    "topic='BMI Categories' AND response LIKE 'Obese%' AND locationabbr NOT IN ('US','UW')",
  brfss_asthma: "questionid='_CASTHM1' AND response='Yes'",
  brfss_diabetes: "topic='Diabetes' AND response='Yes'",
};
export class CDCClient {
  private slot = Promise.resolve();
  private lastStart = -Infinity;
  private axiosInstance: AxiosInstance;

  constructor(appToken?: string) {
    // Create axios instance with retry logic
    const headers: Record<string, string> = {
      'Content-Type': 'application/json',
    };

    // Add X-App-Token header if provided (Socrata standard authentication)
    if (appToken) {
      headers['X-App-Token'] = appToken;
      console.error('CDC Client: Using app token for enhanced rate limits');
    }

    this.axiosInstance = axios.create({
      timeout: 90000,
      headers,
    });
  }
  // Queue actual starts. A delayed timer cannot release multiple requests at once.
  private startRequest(url: string, params: Record<string, unknown>, signal: AbortSignal) {
    const turn = this.slot.then(async () => {
      signal.throwIfAborted();
      let remaining;
      while ((remaining = this.lastStart + REQUEST_DELAY_MS - performance.now()) > 0)
        await wait(Math.ceil(remaining), undefined, { signal });
      signal.throwIfAborted();
      this.lastStart = performance.now();
      return { response: this.axiosInstance.get(url, { params, signal }) };
    });
    this.slot = turn.then(() => {}, () => {});
    return turn;
  }
  /**
   * Make a request to CDC SODA API with rate limiting
   */
  private async makeRequest(
    endpoint: string,
    params: Record<string, any> = {},
    baseUrl: string = CDC_BASE_URL,
    deadline = AbortSignal.timeout(LOOKUP_TIMEOUT_MS),
  ): Promise<any[]> {
    const signal = callSignal(deadline)!;
    const url = `${baseUrl}/${endpoint}.json`;
    try {
      for (let attempt = 0; ; attempt++) {
        try {
          const { response: pending } = await this.startRequest(url, params, signal);
          const response = await pending;
          if (
            !Array.isArray(response.data) ||
            response.data.some(
              (row) => !row || typeof row !== 'object' || Array.isArray(row),
            )
          )
            throw new Error('Invalid CDC dataset response');
          return response.data;
        } catch (error) {
          if (
            attempt >= 3 ||
            !axios.isAxiosError(error) ||
            axios.isCancel(error)
          )
            throw error;
          const status = error.response?.status;
          if (status && status !== 429 && status < 500) throw error;
          const delay = retryDelay(error.response?.headers?.['retry-after']);
          if (delay > 30000) throw error;
          await wait(Math.max(500 * 2 ** attempt, delay), undefined, {
            signal,
          });
        }
      }
    } catch (error: any) {
      calls.getStore()?.throwIfAborted();
      if (signal.aborted) throw new Error('CDC lookup deadline exceeded');
      if (error.response?.status === 429) {
        throw new Error('CDC API rate limit exceeded. Please try again later.');
      } else if (error.response?.status === 403) {
        throw new Error(`Access denied to dataset: ${endpoint}`);
      } else {
        throw new Error(`Failed to fetch CDC data: ${error.message}`, {
          cause: error,
        });
      }
    }
  }

  /**
   * Get PLACES (Local Data for Better Health) data
   */
  async getPlacesData(request: PlacesDataRequest): Promise<CDCResponse> {
    const {
      geography_level,
      year,
      state,
      measure_id,
      location,
      limit,
      offset,
    } = request;

    // Select appropriate dataset
    const datasetKey = `places_${geography_level}_${year}` as DatasetName;
    if (!(datasetKey in DATASETS)) {
      throw new Error(
        `Invalid geography_level/year combination: ${geography_level}/${year}`,
      );
    }

    const datasetId = DATASETS[datasetKey];

    // Build SoQL query parameters
    const params: Record<string, any> = {
      $limit: Math.min(limit, 50000),
      $offset: offset,
    };

    // Build WHERE clause
    const whereClauses: string[] = [];
    if (state && geography_level === 'zcta')
      throw new Error('ZCTA data has no state field');
    if (state) whereClauses.push(`stateabbr='${literal(state.toUpperCase())}'`);
    if (measure_id)
      whereClauses.push(`measureid='${literal(measure_id.toUpperCase())}'`);
    if (location) whereClauses.push(`locationname='${literal(location)}'`);

    if (whereClauses.length > 0) {
      params.$where = whereClauses.join(' AND ');
    }

    params.$order = ':id';
    const data = await this.makeRequest(datasetId, params);
    if (data.some(row => !(row.measureid || row.measure) || !(row.locationid || row.locationname || row.stateabbr))) {
      throw new Error('Missing PLACES measure or geography');
    }

    return {
      dataset: datasetKey,
      count: data.length,
      data,
    };
  }

  /**
   * Get BRFSS (Behavioral Risk Factor Surveillance System) data
   */
  async getBRFSSData(request: BRFSSDataRequest): Promise<CDCResponse> {
    const { dataset_type, year, state, limit, offset } = request;

    const datasetKey = `brfss_${dataset_type}` as DatasetName;
    if (!(datasetKey in DATASETS)) {
      throw new Error(`Invalid BRFSS dataset type: ${dataset_type}`);
    }

    const datasetId = DATASETS[datasetKey];

    const params: Record<string, any> = {
      $limit: Math.min(limit, 50000),
      $offset: offset,
    };

    const whereClauses: string[] = [];
    if (brfssFilters[datasetKey]) whereClauses.push(brfssFilters[datasetKey]);
    if (dataset_type === 'obesity_national' && state)
      throw new Error('Use obesity_state for state queries');
    if (year !== undefined) whereClauses.push(`year='${year}'`);
    if (state)
      whereClauses.push(`locationabbr='${literal(state.toUpperCase())}'`);

    if (whereClauses.length > 0) {
      params.$where = whereClauses.join(' AND ');
    }

    params.$order = ':id';
    const data = await this.makeRequest(datasetId, params);
    if (data.some(row => !(row.locationabbr || row.locationdesc || row.locationid) ||
        !(row.question || row.questionid || row.topic || row.measureid))) {
      throw new Error('Missing BRFSS question or geography');
    }

    return {
      dataset: datasetKey,
      count: data.length,
      data,
    };
  }

  /**
   * Generic search across any CDC dataset
   */
  async searchDataset(request: SearchDatasetRequest): Promise<CDCResponse> {
    const {
      dataset_name,
      select_fields,
      where_clause,
      order_by,
      limit,
      offset,
    } = request;

    // Check if dataset_name is a key in DATASETS or a direct dataset ID
    let datasetId: string;
    if (Object.hasOwn(DATASETS, dataset_name)) {
      datasetId = DATASETS[dataset_name as DatasetName];
    } else {
      if (!/^[a-z0-9]{4}-[a-z0-9]{4}$/.test(dataset_name))
        throw new Error('Invalid dataset name or ID');
      datasetId = dataset_name;
    }

    const params: Record<string, any> = {
      $limit: Math.min(limit, 50000),
      $offset: offset,
    };

    if (select_fields && select_fields.length > 0) {
      params.$select = select_fields.join(',');
    }

    if (where_clause) {
      params.$where = where_clause;
    }

    if (order_by) {
      params.$order = order_by;
    }

    if (Object.hasOwn(brfssFilters, dataset_name))
      params.$where = [
        brfssFilters[dataset_name],
        where_clause && '(' + where_clause + ')',
      ]
        .filter(Boolean)
        .join(' AND ');
    // Try data.cdc.gov first, fall back to chronicdata.cdc.gov
    const signal = AbortSignal.timeout(LOOKUP_TIMEOUT_MS);
    let data: any[];
    try {
      data = await this.makeRequest(datasetId, params, CDC_BASE_URL, signal);
    } catch (error) {
      if ((error as any).cause?.response?.status !== 404) throw error;
      data = await this.makeRequest(
        datasetId,
        params,
        CHRONICDATA_BASE_URL,
        signal,
      );
    }

    return {
      dataset: dataset_name,
      count: data.length,
      data,
    };
  }

  /**
   * Get list of available measures for a dataset
   */
  async getAvailableMeasures(dataset_type: string): Promise<CDCResponse> {
    if (!Object.hasOwn(DATASETS, dataset_type)) {
      throw new Error(`Invalid dataset type: ${dataset_type}`);
    }

    const datasetId = DATASETS[dataset_type as DatasetName];

    const fields = dataset_type.startsWith('places_')
      ? 'measureid,measure'
      : datasetId === DATASETS.brfss_comprehensive
        ? 'questionid,question'
        : null;
    if (!fields)
      throw new Error(
        'Measure lookup supports PLACES and comprehensive BRFSS data',
      );
    const params = {
      $select: fields,
      $group: fields,
      $where: brfssFilters[dataset_type],
      $limit: 1000,
    };
    const data = await this.makeRequest(datasetId, params);

    return {
      dataset: dataset_type,
      measure_count: data.length,
      measures: data,
      count: data.length,
      data,
    };
  }

  /**
   * List all available CDC datasets
   */
  listDatasets(): CDCResponse {
    return {
      available_datasets: Object.keys(DATASETS),
      dataset_descriptions: DATASET_DESCRIPTIONS,
      total_datasets: Object.keys(DATASETS).length,
      count: Object.keys(DATASETS).length,
      data: [],
    };
  }

  // === TIER 1 EXPANSION METHODS ===

  /**
   * Get YRBSS (Youth Risk Behavior Surveillance System) data
   */
  async getYRBSSData(
    state?: string,
    topic?: string,
    year?: number,
    limit: number = 100,
    offset: number = 0,
  ): Promise<CDCResponse> {
    const datasetId = DATASETS.yrbss_high_school;

    const params: Record<string, any> = {
      $limit: Math.min(limit, 50000),
      $offset: offset,
      $order: ':id',
    };

    const whereClauses: string[] = [];
    if (state)
      whereClauses.push(`locationabbr='${literal(state.toUpperCase())}'`);
    if (year) whereClauses.push(`year=${year}`);
    if (topic) {
      // Topic mapping to YRBSS question categories
      const topicMap: Record<string, string> = {
        substance_use:
          "topic LIKE '%Tobacco%' OR topic LIKE '%Alcohol%' OR topic LIKE '%Marijuana%'",
        mental_health: "topic LIKE '%Mental Health%' OR topic LIKE '%Suicide%'",
        violence: "topic LIKE '%Violence%' OR topic LIKE '%Bullying%'",
        sexual_behaviors: "topic LIKE '%Sexual%'",
        nutrition:
          "topic LIKE '%Dietary%' OR topic LIKE '%Fruit%' OR topic LIKE '%Vegetable%'",
        physical_activity:
          "topic LIKE '%Physical Activity%' OR topic LIKE '%Sports%'",
      };
      if (topicMap[topic]) {
        whereClauses.push(`(${topicMap[topic]})`);
      }
    }

    if (whereClauses.length > 0) {
      params.$where = whereClauses.join(' AND ');
    }

    const data = await this.makeRequest(datasetId, params);

    return {
      dataset: 'yrbss_high_school',
      count: data.length,
      data,
    };
  }

  /**
   * Get respiratory surveillance data (RSV/COVID-19/Flu combined)
   */
  async getRespiratorySurveillance(
    virus?: string,
    state?: string,
    year?: number,
    limit: number = 100,
    offset: number = 0,
  ): Promise<CDCResponse> {
    const datasetId = DATASETS.respiratory_combined;

    const params: Record<string, any> = {
      $limit: Math.min(limit, 50000),
      $offset: offset,
      $order: 'date DESC',
    };

    const whereClauses: string[] = [];
    if (state) whereClauses.push(`state='${literal(stateName(state))}'`);
    if (year)
      whereClauses.push(
        `date >= '${year}-01-01' AND date < '${year + 1}-01-01'`,
      );
    if (virus && virus !== 'combined') {
      const networks: Record<string, string> = {
        rsv: 'RSV-NET',
        covid: 'COVID-NET',
        flu: 'FluSurv-NET',
      };
      whereClauses.push(`surveillance_network='${networks[virus]}'`);
    }
    if (whereClauses.length > 0) {
      params.$where = whereClauses.join(' AND ');
    }

    const data = await this.makeRequest(datasetId, params);

    return {
      dataset: 'respiratory_combined',
      count: data.length,
      data,
    };
  }

  /**
   * Get vaccination coverage data (teen/pregnant/kindergarten)
   */
  async getVaccinationCoverage(
    age_group: string,
    state?: string,
    vaccine_type?: string,
    year?: number,
    limit: number = 100,
    offset: number = 0,
  ): Promise<CDCResponse> {
    // Select appropriate dataset based on age group
    const datasetMap: Record<string, DatasetName> = {
      teen: 'teen_vaccinations',
      pregnant: 'pregnant_vaccinations',
      kindergarten: 'kindergarten_vaccinations',
    };

    const datasetKey = datasetMap[age_group] || 'teen_vaccinations';
    const datasetId = DATASETS[datasetKey as DatasetName];

    const params: Record<string, any> = {
      $limit: Math.min(limit, 50000),
      $offset: offset,
    };

    const whereClauses: string[] = [];
    if (state) whereClauses.push(`geography='${literal(stateName(state))}'`);
    if (year) whereClauses.push(`year_season LIKE '${year}%'`);
    if (vaccine_type) {
      const vaccineMap: Record<string, string> = {
        hpv: "vaccine LIKE '%HPV%'",
        tdap: "vaccine LIKE '%Tdap%' OR vaccine LIKE '%DTaP%'",
        menacwy: "vaccine LIKE '%MenACWY%' OR vaccine LIKE '%Meningococcal%'",
        flu: "vaccine LIKE '%Influenza%' OR vaccine LIKE '%Flu%'",
      };
      if (vaccineMap[vaccine_type]) {
        whereClauses.push(`(${vaccineMap[vaccine_type]})`);
      }
    }

    if (whereClauses.length > 0) {
      params.$where = whereClauses.join(' AND ');
    }

    const data = await this.makeRequest(datasetId, params);

    return {
      dataset: `vaccination_coverage_${age_group}`,
      count: data.length,
      data,
    };
  }

  /**
   * Get birth statistics data
   */
  async getBirthStatistics(
    indicator?: string,
    state?: string,
    year?: number,
    limit: number = 100,
    offset: number = 0,
  ): Promise<CDCResponse> {
    if (state) throw new Error('The quarterly birth dataset is national');
    const datasetId = DATASETS.vsrr_birth_quarterly;
    const params: Record<string, any> = {
      $limit: limit,
      $offset: offset,
      $order: 'year_and_quarter DESC',
    };
    const whereClauses: string[] = [];
    if (year) whereClauses.push(`year_and_quarter LIKE '${year} %'`);
    const filters: Record<string, string> = {
      birth_rate: "topic='Birth Rates'",
      preterm: "indicator LIKE 'Total preterm%'",
      cesarean: "indicator='Cesarean'",
      low_birth_weight: "indicator LIKE 'Low birthweight%'",
    };
    whereClauses.push(filters[indicator || 'birth_rate']);
    if (whereClauses.length > 0) {
      params.$where = whereClauses.join(' AND ');
    }

    const data = await this.makeRequest(datasetId, params);

    return {
      dataset: 'birth_statistics',
      count: data.length,
      data,
    };
  }

  /**
   * Get environmental health data (air quality)
   */
  async getEnvironmentalHealth(
    pollutant?: string,
    state?: string,
    county?: string,
    year?: number,
    limit: number = 100,
    offset: number = 0,
  ): Promise<CDCResponse> {
    const where: string[] = [];
    if (state || county) {
      if (
        !state ||
        !/^\d{1,2}$/.test(state) ||
        (county && !/^\d{1,3}$/.test(county))
      )
        throw new Error('Use state and county FIPS codes for air quality');
      where.push(`statefips='${Number(state)}'`);
      if (county) where.push(`countyfips='${Number(county)}'`);
    }
    if (year) where.push(`year=${year}`);
    const data: any[] = [];
    const signal = AbortSignal.timeout(LOOKUP_TIMEOUT_MS);
    for (const [name, id] of Object.entries({
      pm25: DATASETS.air_quality_tracking,
      ozone: DATASETS.air_quality_ozone,
    })) {
      if (pollutant && pollutant !== 'combined' && pollutant !== name) continue;
      const rows = await this.makeRequest(
        id,
        {
          $limit: limit,
          $offset: offset,
          $where: where.join(' AND ') || undefined,
          $order: 'year DESC',
        },
        CDC_BASE_URL,
        signal,
      );
      data.push(...rows.map((row) => ({ ...row, pollutant: name })));
    }
    return { dataset: 'air_quality_tracking', count: data.length, data };
  }
  /**
   * Get tobacco impact data (SAMMEC - Smoking-Attributable Mortality, Morbidity, Economic Costs)
   */
  async getTobaccoImpact(
    impact_type?: string,
    state?: string,
    year?: number,
    limit: number = 100,
    offset: number = 0,
  ): Promise<CDCResponse> {
    const datasetId = DATASETS.sammec_smoking_impact;

    const params: Record<string, any> = {
      $limit: Math.min(limit, 50000),
      $offset: offset,
    };

    const whereClauses: string[] = [];
    if (state)
      whereClauses.push(`locationabbr='${literal(state.toUpperCase())}'`);
    if (year) whereClauses.push(`year=${year}`);
    if (impact_type) {
      const impactMap: Record<string, string> = {
        mortality: "measureid LIKE '%MORT%' OR measureid LIKE '%DEATH%'",
        morbidity: "measureid LIKE '%MORB%' OR measureid LIKE '%ILL%'",
        economic_cost: "measureid LIKE '%COST%' OR measureid LIKE '%ECONOMIC%'",
      };
      if (impactMap[impact_type]) {
        whereClauses.push(`(${impactMap[impact_type]})`);
      }
    }

    if (whereClauses.length > 0) {
      params.$where = whereClauses.join(' AND ');
    }

    const data = await this.makeRequest(
      datasetId,
      params,
      CHRONICDATA_BASE_URL,
    );

    return {
      dataset: 'sammec_smoking_impact',
      count: data.length,
      data,
    };
  }

  /**
   * Get oral and vision health data
   */
  async getOralVisionHealth(
    health_domain: string,
    state?: string,
    year?: number,
    limit: number = 100,
    offset: number = 0,
  ): Promise<CDCResponse> {
    // Select appropriate dataset based on health domain
    const datasetId =
      health_domain === 'oral'
        ? DATASETS.oral_health_indicators
        : DATASETS.vision_health;

    const params: Record<string, any> = {
      $limit: Math.min(limit, 50000),
      $offset: offset,
    };

    const whereClauses: string[] = [];
    if (state)
      whereClauses.push(`locationabbr='${literal(state.toUpperCase())}'`);
    if (year) whereClauses.push(`year=${year}`);

    if (whereClauses.length > 0) {
      params.$where = whereClauses.join(' AND ');
    }

    const data = await this.makeRequest(
      datasetId,
      params,
      CHRONICDATA_BASE_URL,
    );

    return {
      dataset:
        health_domain === 'oral' ? 'oral_health_indicators' : 'vision_health',
      count: data.length,
      data,
    };
  }

  // === TIER 2 EXPANSION METHODS ===

  /**
   * Get injury surveillance data (TBI, motor vehicle)
   */
  async getInjurySurveillance(
    injury_type: string = 'tbi',
    state?: string,
    mechanism?: string,
    year?: number,
    limit: number = 100,
    offset: number = 0,
  ): Promise<CDCResponse> {
    const datasetId = DATASETS.tbi_surveillance;

    const params: Record<string, any> = {
      $limit: Math.min(limit, 50000),
      $offset: offset,
      $order: 'year DESC',
    };

    if (state || injury_type !== 'tbi' || (mechanism && mechanism !== 'all'))
      throw new Error('This TBI dataset supports national totals by year only');
    if (year) params.$where = `year=${year}`;
    const data = await this.makeRequest(datasetId, params);

    return {
      dataset: 'tbi_surveillance',
      count: data.length,
      data,
    };
  }

  /**
   * Get tobacco policy data (legislation, Medicaid coverage)
   */
  async getTobaccoPolicy(
    policy_type: string,
    state?: string,
    venue?: string,
    year?: number,
    limit: number = 100,
    offset: number = 0,
  ): Promise<CDCResponse> {
    // Select dataset based on policy type
    const datasetMap: Record<string, string> = {
      smokefree_air: DATASETS.smokefree_air_legislation,
      medicaid_cessation: DATASETS.medicaid_cessation_coverage,
      // Tier 3 Expansion
      licensure: DATASETS.tobacco_licensure,
      tax: DATASETS.tobacco_tax,
      ecigarette: DATASETS.ecigarette_legislation,
    };

    const datasetId =
      datasetMap[policy_type] || DATASETS.smokefree_air_legislation;

    const params: Record<string, any> = {
      $limit: Math.min(limit, 50000),
      $offset: offset,
    };

    const whereClauses: string[] = [];
    if (state)
      whereClauses.push(`locationabbr='${literal(state.toUpperCase())}'`);
    if (year) whereClauses.push(`year=${year}`);
    if (venue && venue !== 'all' && policy_type === 'smokefree_air') {
      const venueMap: Record<string, string> = {
        workplace: "locationtype='Private Worksites'",
        restaurant: "locationtype='Restaurants'",
        bar: "locationtype='Bars'",
        government: "locationtype='Government Worksites'",
        school: "locationtype='Schools'",
      };
      if (venueMap[venue]) {
        whereClauses.push(venueMap[venue]);
      }
    }

    if (whereClauses.length > 0) {
      params.$where = whereClauses.join(' AND ');
    }

    const data = await this.makeRequest(
      datasetId,
      params,
      CHRONICDATA_BASE_URL,
    );

    return {
      dataset: `tobacco_policy_${policy_type}`,
      count: data.length,
      data,
    };
  }

  /**
   * Get infectious disease surveillance data (pneumococcal, foodborne/waterborne)
   */
  async getInfectiousDisease(
    disease: string,
    state?: string,
    serotype?: string,
    pathogen?: string,
    year?: number,
    limit: number = 100,
    offset: number = 0,
  ): Promise<CDCResponse> {
    // Select dataset based on disease type
    const datasetMap: Record<string, string> = {
      pneumococcal: DATASETS.pneumococcal_disease,
      foodborne: DATASETS.foodborne_outbreaks,
      waterborne: DATASETS.foodborne_outbreaks, // NORS covers both
    };

    const datasetId = datasetMap[disease] || DATASETS.pneumococcal_disease;

    const params: Record<string, any> = {
      $limit: Math.min(limit, 50000),
      $offset: offset,
      $order: 'year DESC',
    };

    const whereClauses: string[] = [];
    if (year) whereClauses.push(`year=${year}`);
    if (disease === 'pneumococcal') {
      if (state || pathogen)
        throw new Error('Use serotype for site-level pneumococcal data');
      if (serotype) whereClauses.push(`ipd_serotype='${literal(serotype)}'`);
    } else {
      if (serotype)
        throw new Error('Serotype is unavailable for these records');
      if (state) whereClauses.push(`state='${literal(stateName(state))}'`);
      if (pathogen) whereClauses.push(`etiology LIKE '%${literal(pathogen)}%'`);
      whereClauses.push(
        disease === 'waterborne'
          ? "primary_mode='Water'"
          : "primary_mode='Food'",
      );
    }
    if (whereClauses.length > 0) {
      params.$where = whereClauses.join(' AND ');
    }

    const data = await this.makeRequest(datasetId, params);

    return {
      dataset: `infectious_disease_${disease}`,
      count: data.length,
      data,
    };
  }

  /**
   * === PHASE 4 EXPANSION ===
   * Real-time outbreak detection, vaccination tracking, overdose monitoring
   */

  /**
   * Get NNDSS surveillance data (National Notifiable Diseases Surveillance System)
   * Real-time disease outbreak detection for 50+ notifiable diseases
   */
  async getNNDSSSurveillance(
    nndss_disease: string,
    year?: string,
    state?: string,
    limit: number = 100,
    offset: number = 0,
  ): Promise<CDCResponse> {
    // Dataset mapping for different diseases
    const datasetMap: Record<string, string> = {
      arboviral: DATASETS.nndss_arboviral,
      hepatitis: DATASETS.nndss_hepatitis,
      tuberculosis: year
        ? (DATASETS[`nndss_tb_${year}` as keyof typeof DATASETS] as string) ||
          DATASETS.nndss_tuberculosis
        : DATASETS.nndss_tuberculosis,
      rubella: DATASETS.nndss_rubella,
      pertussis: DATASETS.nndss_pertussis,
      haemophilus: DATASETS.nndss_haemophilus,
      qfever: DATASETS.nndss_qfever,
      botulism: DATASETS.nndss_botulism,
    };

    const datasetId = datasetMap[nndss_disease];
    if (!datasetId) throw new Error('Select one NNDSS disease');

    const params: Record<string, any> = {
      $limit: Math.min(limit, 50000),
      $offset: offset,
    };

    // Add state filter if provided
    const whereClauses: string[] = [];
    if (year) whereClauses.push(`mmwr_year=${year}`);
    if (state) {
      whereClauses.push(
        `reporting_area='${literal(stateName(state).toUpperCase())}'`,
      );
    }

    if (whereClauses.length > 0) {
      params.$where = whereClauses.join(' AND ');
    }

    const data = await this.makeRequest(datasetId, params);

    return {
      dataset: `nndss_${nndss_disease}`,
      count: data.length,
      data,
    };
  }

  /**
   * Get COVID-19 vaccination data (county-level tracking with equity metrics)
   */
  async getCovidVaccination(
    vax_geography: string = 'state',
    state?: string,
    county?: string,
    equity_metrics?: boolean,
    limit: number = 100,
    offset: number = 0,
  ): Promise<CDCResponse> {
    // Choose dataset based on geographic level
    let datasetId: string;
    if (vax_geography === 'county' || county) {
      datasetId = DATASETS.covid_vax_county;
    } else if (vax_geography === 'national') {
      datasetId = DATASETS.covid_vax_jurisdiction;
    } else {
      datasetId = DATASETS.covid_vax_jurisdiction;
    }

    const params: Record<string, any> = {
      $limit: Math.min(limit, 50000),
      $offset: offset,
      $order: 'date DESC',
    };

    // Build filters
    const whereClauses: string[] = [];
    if (equity_metrics && datasetId !== DATASETS.covid_vax_county)
      throw new Error('Use county records for equity metrics');
    if (vax_geography === 'national' && (state || county))
      throw new Error('National data cannot be filtered by state or county');
    if (vax_geography === 'national') whereClauses.push("location='US'");
    if (state)
      whereClauses.push(
        `${datasetId === DATASETS.covid_vax_county ? 'recip_state' : 'location'}='${literal(state.toUpperCase())}'`,
      );
    if (county) whereClauses.push(`recip_county='${literal(county)}'`);
    if (whereClauses.length > 0) {
      params.$where = whereClauses.join(' AND ');
    }

    const data = await this.makeRequest(datasetId, params);

    return {
      dataset: `covid_vax_${vax_geography}`,
      count: data.length,
      data,
    };
  }

  /**
   * Get drug overdose surveillance data
   * Real-time overdose crisis monitoring with drug-specific tracking
   */
  async getOverdoseSurveillance(
    overdose_geography: string = 'state',
    drug_type: string = 'all',
    provisional: boolean = true,
    state?: string,
    county?: string,
    limit: number = 100,
    offset: number = 0,
  ): Promise<CDCResponse> {
    // Choose dataset based on parameters
    let datasetId: string;
    if (county || overdose_geography === 'county') {
      datasetId = DATASETS.overdose_county;
    } else if (drug_type !== 'all') {
      datasetId = DATASETS.overdose_by_drug;
    } else if (provisional) {
      datasetId = DATASETS.overdose_provisional_state;
    } else {
      datasetId = DATASETS.overdose_demographics;
    }

    const params: Record<string, any> = {
      $limit: Math.min(limit, 50000),
      $offset: offset,
    };

    // Build filters
    const whereClauses: string[] = [];
    if (overdose_geography === 'national' && (state || county))
      throw new Error('National data cannot be filtered by state or county');
    if (datasetId === DATASETS.overdose_county) {
      if (drug_type !== 'all' || !provisional)
        throw new Error('County data is provisional and covers all drugs');
      if (state)
        whereClauses.push(`st_abbrev='${literal(state.toUpperCase())}'`);
      if (county) whereClauses.push(`countyname='${literal(county)}'`);
    } else if (datasetId === DATASETS.overdose_by_drug) {
      if (!provisional) throw new Error('Drug-specific data is provisional');
      if (state || overdose_geography !== 'national')
        throw new Error(
          'Drug-specific overdose data covers the US and regions only. Select national geography.',
        );
      if (overdose_geography === 'national')
        whereClauses.push("jurisdiction_occurrence='United States'");
      whereClauses.push(`lower(drug_involved) LIKE '%${drug_type}%'`);
    } else if (datasetId === DATASETS.overdose_provisional_state) {
      if (state) whereClauses.push(`state='${literal(state.toUpperCase())}'`);
      if (overdose_geography === 'national') whereClauses.push("state='US'");
    } else if (state) throw new Error('Final demographic data is national');
    if (whereClauses.length > 0) {
      params.$where = whereClauses.join(' AND ');
    }

    const data = await this.makeRequest(datasetId, params);

    return {
      dataset: `overdose_${overdose_geography}_${drug_type}`,
      count: data.length,
      data,
    };
  }
}
