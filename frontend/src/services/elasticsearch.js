import axios from 'axios';

const ES_BASE_URL = '/anomaly-results';

export const fetchAnomalies = async (startTime, endTime, page = 0, size = 50) => {
  const query = {
    query: {
      bool: {
        must: [
          { term: { isAnomaly: true } },
          {
            range: {
              detectionTime: {
                gte: startTime.toISOString(),
                lte: endTime.toISOString(),
                format: 'strict_date_optional_time'
              }
            }
          }
        ]
      }
    },
    sort: [
      { detectionTime: { order: 'desc' } }
    ],
    from: page * size,
    size: size
  };

  try {
    const response = await axios.post(`${ES_BASE_URL}/_search`, query);
    return {
      total: response.data.hits.total.value,
      anomalies: response.data.hits.hits.map(hit => ({
        id: hit._id,
        ...hit._source
      }))
    };
  } catch (error) {
    console.error('Error fetching anomalies:', error);
    if (error.response?.status === 404) {
      return { total: 0, anomalies: [] };
    }
    throw error;
  }
};

export const fetchStatistics = async (startTime, endTime) => {
  const query = {
    query: {
      bool: {
        must: [
          { term: { isAnomaly: true } },
          {
            range: {
              detectionTime: {
                gte: startTime.toISOString(),
                lte: endTime.toISOString(),
                format: 'strict_date_optional_time'
              }
            }
          }
        ]
      }
    },
    size: 0,
    aggs: {
      by_severity: {
        terms: { field: 'severity.keyword' }
      },
      by_type: {
        terms: { field: 'anomalyType.keyword' }
      },
      avg_score: {
        avg: { field: 'anomalyScore' }
      },
      over_time: {
        date_histogram: {
          field: 'detectionTime',
          interval: 'hour'
        },
        aggs: {
          count: { value_count: { field: 'isAnomaly' } }
        }
      }
    }
  };

  try {
    const response = await axios.post(`${ES_BASE_URL}/_search`, query);
    const aggregations = response.data.aggregations || {};
    
    return {
      totalAnomalies: response.data.hits.total.value,
      bySeverity: (aggregations.by_severity?.buckets || []).map(b => ({
        severity: b.key,
        count: b.doc_count
      })),
      byType: (aggregations.by_type?.buckets || []).map(b => ({
        type: b.key,
        count: b.doc_count
      })),
      avgScore: aggregations.avg_score?.value || 0,
      overTime: (aggregations.over_time?.buckets || []).map(b => ({
        time: b.key_as_string,
        count: b.doc_count
      }))
    };
  } catch (error) {
    console.error('Error fetching statistics:', error);
    if (error.response?.status === 404) {
      return {
        totalAnomalies: 0,
        bySeverity: [],
        byType: [],
        avgScore: 0,
        overTime: []
      };
    }
    throw error;
  }
};
