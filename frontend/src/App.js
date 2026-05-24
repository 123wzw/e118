import React, { useState, useEffect, useCallback } from 'react';
import {
  Container,
  Typography,
  Box,
  AppBar,
  Toolbar,
  CircularProgress,
  Alert,
  Grid,
  Paper,
  Tabs,
  Tab
} from '@mui/material';
import { LineChart, Line, XAxis, YAxis, CartesianGrid, Tooltip as RechartsTooltip, ResponsiveContainer } from 'recharts';
import AnalyticsIcon from '@mui/icons-material/Analytics';
import TimelineIcon from '@mui/icons-material/Timeline';
import PsychologyIcon from '@mui/icons-material/Psychology';
import StatisticsCards from './components/StatisticsCards';
import TimeRangeSelector from './components/TimeRangeSelector';
import AnomalyList from './components/AnomalyList';
import RootCauseAnalysis from './components/RootCauseAnalysis';
import RootCauseList from './components/RootCauseList';
import { fetchAnomalies, fetchStatistics } from './services/elasticsearch';
import { fetchRootCauseResults } from './services/neo4j';

const App = () => {
  const [activeTab, setActiveTab] = useState(0);
  const [timeRange, setTimeRange] = useState('24h');
  const [anomalies, setAnomalies] = useState([]);
  const [rootCauseResults, setRootCauseResults] = useState([]);
  const [statistics, setStatistics] = useState({
    totalAnomalies: 0,
    bySeverity: [],
    byType: [],
    avgScore: 0,
    overTime: []
  });
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState(null);
  const [page, setPage] = useState(0);
  const [pageSize, setPageSize] = useState(50);
  const [total, setTotal] = useState(0);
  const [rcaTotal, setRcaTotal] = useState(0);
  const [selectedRca, setSelectedRca] = useState(null);
  const [rcaDialogOpen, setRcaDialogOpen] = useState(false);

  const getTimeRange = useCallback((range) => {
    const endTime = new Date();
    const startTime = new Date();
    
    switch (range) {
      case '1h':
        startTime.setHours(startTime.getHours() - 1);
        break;
      case '6h':
        startTime.setHours(startTime.getHours() - 6);
        break;
      case '24h':
        startTime.setHours(startTime.getHours() - 24);
        break;
      case '7d':
        startTime.setDate(startTime.getDate() - 7);
        break;
      case '30d':
        startTime.setDate(startTime.getDate() - 30);
        break;
      default:
        startTime.setHours(startTime.getHours() - 24);
    }
    
    return { startTime, endTime };
  }, []);

  const loadAnomalyData = useCallback(async () => {
    setLoading(true);
    setError(null);
    
    try {
      const { startTime, endTime } = getTimeRange(timeRange);
      
      const [anomaliesResult, statsResult] = await Promise.all([
        fetchAnomalies(startTime, endTime, page, pageSize),
        fetchStatistics(startTime, endTime)
      ]);
      
      setAnomalies(anomaliesResult.anomalies);
      setTotal(anomaliesResult.total);
      setStatistics(statsResult);
    } catch (err) {
      setError('加载数据失败，请确保Elasticsearch服务正在运行');
      console.error(err);
    } finally {
      setLoading(false);
    }
  }, [timeRange, page, pageSize, getTimeRange]);

  const loadRootCauseData = useCallback(async () => {
    setLoading(true);
    try {
      const { startTime, endTime } = getTimeRange(timeRange);
      const result = await fetchRootCauseResults(startTime, endTime, page, pageSize);
      setRootCauseResults(result.results);
      setRcaTotal(result.total);
    } catch (err) {
      console.error('Failed to load root cause data:', err);
    } finally {
      setLoading(false);
    }
  }, [timeRange, page, pageSize, getTimeRange]);

  useEffect(() => {
    if (activeTab === 0) {
      loadAnomalyData();
    } else if (activeTab === 1) {
      loadRootCauseData();
    }
  }, [activeTab, loadAnomalyData, loadRootCauseData]);

  const handleTimeRangeChange = (newRange) => {
    setTimeRange(newRange);
    setPage(0);
  };

  const handlePageChange = (event, newPage) => {
    setPage(newPage);
  };

  const handlePageSizeChange = (event) => {
    setPageSize(parseInt(event.target.value, 10));
    setPage(0);
  };

  const handleViewRootCause = (rca) => {
    setSelectedRca(rca);
    setRcaDialogOpen(true);
  };

  const formatChartData = (data) => {
    return data.map(item => ({
      ...item,
      time: new Date(item.time).toLocaleTimeString('zh-CN', { hour: '2-digit', minute: '2-digit' })
    }));
  };

  return (
    <Box sx={{ flexGrow: 1 }}>
      <AppBar position="static">
        <Toolbar>
          <AnalyticsIcon sx={{ mr: 2 }} />
          <Typography variant="h6" component="div" sx={{ flexGrow: 1 }}>
            日志异常检测平台
          </Typography>
        </Toolbar>
      </AppBar>

      <Container maxWidth="xl" sx={{ mt: 4, mb: 4 }}>
        {error && (
          <Alert severity="warning" sx={{ mb: 3 }}>
            {error}
          </Alert>
        )}

        <TimeRangeSelector
          timeRange={timeRange}
          onTimeRangeChange={handleTimeRangeChange}
          onRefresh={() => activeTab === 0 ? loadAnomalyData() : loadRootCauseData()}
        />

        <Paper sx={{ mb: 3 }}>
          <Tabs
            value={activeTab}
            onChange={(e, newValue) => setActiveTab(newValue)}
            variant="fullWidth"
          >
            <Tab 
              icon={<TimelineIcon />} 
              label="异常检测" 
              iconPosition="start"
            />
            <Tab 
              icon={<PsychologyIcon />} 
              label="根因分析" 
              iconPosition="start"
            />
          </Tabs>
        </Paper>

        {loading ? (
          <Box display="flex" justifyContent="center" my={4}>
            <CircularProgress />
          </Box>
        ) : (
          <>
            {activeTab === 0 && (
              <>
                <StatisticsCards statistics={statistics} />

                <Grid container spacing={3} mb={3}>
                  <Grid item xs={12} md={12}>
                    <Paper sx={{ p: 2 }}>
                      <Typography variant="h6" gutterBottom>
                        异常趋势
                      </Typography>
                      <Box height={300}>
                        <ResponsiveContainer width="100%" height="100%">
                          <LineChart data={formatChartData(statistics.overTime)}>
                            <CartesianGrid strokeDasharray="3 3" />
                            <XAxis dataKey="time" />
                            <YAxis />
                            <RechartsTooltip />
                            <Line 
                              type="monotone" 
                              dataKey="count" 
                              stroke="#1976d2" 
                              strokeWidth={2}
                              name="异常数量"
                            />
                          </LineChart>
                        </ResponsiveContainer>
                      </Box>
                    </Paper>
                  </Grid>
                </Grid>

                <AnomalyList
                  anomalies={anomalies}
                  total={total}
                  page={page}
                  pageSize={pageSize}
                  onPageChange={handlePageChange}
                  onPageSizeChange={handlePageSizeChange}
                />
              </>
            )}

            {activeTab === 1 && (
              <RootCauseList
                results={rootCauseResults}
                total={rcaTotal}
                page={page}
                pageSize={pageSize}
                onPageChange={handlePageChange}
                onPageSizeChange={handlePageSizeChange}
                onViewDetail={handleViewRootCause}
              />
            )}
          </>
        )}
      </Container>

      <RootCauseAnalysis
        result={selectedRca}
        open={rcaDialogOpen}
        onClose={() => setRcaDialogOpen(false)}
      />
    </Box>
  );
};

export default App;
