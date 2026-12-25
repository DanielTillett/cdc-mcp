import axios from 'axios';
axios.defaults.adapter = async (config) => ({
  data: config.url.includes('bad0-data')
    ? {}
    : [{ url: config.url, ...config.params }],
  status: 200,
  config,
});
