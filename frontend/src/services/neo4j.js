import axios from 'axios';

const NEO4J_API_BASE = '/neo4j-api';
const RCA_INDEX = 'root-cause-results';

export const fetchRootCauseResults = async (startTime, endTime, page = 0, size = 20) => {
  const query = {
    query: {
      bool: {
        must: [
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
    const response = await axios.post(`/${RCA_INDEX}/_search`, query);
    return {
      total: response.data.hits.total.value,
      results: response.data.hits.hits.map(hit => ({
        id: hit._id,
        ...hit._source
      }))
    };
  } catch (error) {
    console.error('Error fetching root cause results:', error);
    if (error.response?.status === 404) {
      return { total: 0, results: [] };
    }
    throw error;
  }
};

export const fetchRootCauseDetail = async (anomalyId) => {
  try {
    const response = await axios.get(`/${RCA_INDEX}/_doc/${anomalyId}`);
    return {
      id: response.data._id,
      ...response.data._source
    };
  } catch (error) {
    console.error('Error fetching root cause detail:', error);
    throw error;
  }
};

export const fetchGraphData = async (anomalyId) => {
  try {
    const query = {
      query: {
        term: {
          anomalyId: anomalyId
        }
      }
    };
    
    const response = await axios.post(`/${RCA_INDEX}/_search`, query);
    
    if (response.data.hits.total.value === 0) {
      return { nodes: [], links: [] };
    }

    const rcaData = response.data.hits.hits[0]._source;
    
    const nodes = (rcaData.nodes || []).map(node => ({
      id: node.id,
      label: node.label,
      name: node.name,
      type: node.type,
      properties: node.properties || {}
    }));

    const links = (rcaData.relationships || []).map(rel => ({
      source: rel.sourceNodeId,
      target: rel.targetNodeId,
      type: rel.relationshipType,
      weight: rel.weight
    }));

    return { nodes, links };
  } catch (error) {
    console.error('Error fetching graph data:', error);
    return { nodes: [], links: [] };
  }
};

export const fetchGraphFromNeo4j = async (anomalyId) => {
  try {
    const cypherQuery = `
      MATCH (a:Anomaly {id: $anomalyId})-[r]->(n)
      RETURN a, r, n
      UNION
      MATCH (a:Anomaly {id: $anomalyId})<-[r]-(n)
      RETURN a, r, n
    `;

    const response = await axios.post(`${NEO4J_API_BASE}/db/neo4j/tx/commit`, {
      statements: [{
        statement: cypherQuery,
        parameters: { anomalyId: `anomaly:${anomalyId}` }
      }]
    });

    return parseNeo4jResponse(response.data);
  } catch (error) {
    console.error('Error fetching graph from Neo4j:', error);
    return { nodes: [], links: [] };
  }
};

const parseNeo4jResponse = (data) => {
  const nodes = new Map();
  const links = [];

  if (data.results && data.results.length > 0 && data.results[0].data) {
    for (const row of data.results[0].data) {
      for (const element of row.graph.nodes) {
        if (!nodes.has(element.id)) {
          nodes.set(element.id, {
            id: element.id,
            label: element.labels[0] || 'Node',
            name: element.properties.name || element.id,
            properties: element.properties
          });
        }
      }

      for (const rel of row.graph.relationships) {
        links.push({
          source: rel.startNode,
          target: rel.endNode,
          type: rel.type,
          weight: rel.properties?.weight || 1.0
        });
      }
    }
  }

  return {
    nodes: Array.from(nodes.values()),
    links: links
  };
};
