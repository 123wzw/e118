import React from 'react';
import { Grid, Card, CardContent, Typography, Box } from '@mui/material';
import WarningIcon from '@mui/icons-material/Warning';
import ErrorIcon from '@mui/icons-material/Error';
import ShowChartIcon from '@mui/icons-material/ShowChart';
import TimelineIcon from '@mui/icons-material/Timeline';

const StatisticsCards = ({ statistics }) => {
  const getSeverityColor = (severity) => {
    switch (severity) {
      case 'CRITICAL': return '#f44336';
      case 'HIGH': return '#ff9800';
      case 'MEDIUM': return '#ffc107';
      default: return '#4caf50';
    }
  };

  return (
    <Grid container spacing={3} mb={3}>
      <Grid item xs={12} sm={6} md={3}>
        <Card>
          <CardContent>
            <Box display="flex" alignItems="center" justifyContent="space-between">
              <Box>
                <Typography color="textSecondary" gutterBottom>
                  异常总数
                </Typography>
                <Typography variant="h4" component="div">
                  {statistics.totalAnomalies}
                </Typography>
              </Box>
              <WarningIcon sx={{ fontSize: 40, color: 'error.main' }} />
            </Box>
          </CardContent>
        </Card>
      </Grid>

      <Grid item xs={12} sm={6} md={3}>
        <Card>
          <CardContent>
            <Box display="flex" alignItems="center" justifyContent="space-between">
              <Box>
                <Typography color="textSecondary" gutterBottom>
                  平均异常分数
                </Typography>
                <Typography variant="h4" component="div">
                  {(statistics.avgScore * 100).toFixed(1)}%
                </Typography>
              </Box>
              <ShowChartIcon sx={{ fontSize: 40, color: 'primary.main' }} />
            </Box>
          </CardContent>
        </Card>
      </Grid>

      <Grid item xs={12} sm={6} md={3}>
        <Card>
          <CardContent>
            <Box display="flex" alignItems="center" justifyContent="space-between">
              <Box>
                <Typography color="textSecondary" gutterBottom>
                  严重异常
                </Typography>
                <Typography 
                  variant="h4" 
                  component="div"
                  sx={{ color: getSeverityColor('CRITICAL') }}
                >
                  {statistics.bySeverity.find(s => s.severity === 'CRITICAL')?.count || 0}
                </Typography>
              </Box>
              <ErrorIcon sx={{ fontSize: 40, color: getSeverityColor('CRITICAL') }} />
            </Box>
          </CardContent>
        </Card>
      </Grid>

      <Grid item xs={12} sm={6} md={3}>
        <Card>
          <CardContent>
            <Box display="flex" alignItems="center" justifyContent="space-between">
              <Box>
                <Typography color="textSecondary" gutterBottom>
                  异常类型数
                </Typography>
                <Typography variant="h4" component="div">
                  {statistics.byType.length}
                </Typography>
              </Box>
              <TimelineIcon sx={{ fontSize: 40, color: 'secondary.main' }} />
            </Box>
          </CardContent>
        </Card>
      </Grid>
    </Grid>
  );
};

export default StatisticsCards;
