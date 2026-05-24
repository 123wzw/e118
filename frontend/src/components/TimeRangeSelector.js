import React from 'react';
import { Box, FormControl, InputLabel, Select, MenuItem, Button, Grid } from '@mui/material';
import RefreshIcon from '@mui/icons-material/Refresh';

const TimeRangeSelector = ({ timeRange, onTimeRangeChange, onRefresh }) => {
  const presetRanges = [
    { label: '最近1小时', value: '1h' },
    { label: '最近6小时', value: '6h' },
    { label: '最近24小时', value: '24h' },
    { label: '最近7天', value: '7d' },
    { label: '最近30天', value: '30d' },
  ];

  return (
    <Box mb={3}>
      <Grid container spacing={2} alignItems="center">
        <Grid item xs={12} sm={6} md={4}>
          <FormControl fullWidth>
            <InputLabel>时间范围</InputLabel>
            <Select
              value={timeRange}
              label="时间范围"
              onChange={(e) => onTimeRangeChange(e.target.value)}
            >
              {presetRanges.map((range) => (
                <MenuItem key={range.value} value={range.value}>
                  {range.label}
                </MenuItem>
              ))}
            </Select>
          </FormControl>
        </Grid>
        <Grid item>
          <Button
            variant="contained"
            startIcon={<RefreshIcon />}
            onClick={onRefresh}
          >
            刷新
          </Button>
        </Grid>
      </Grid>
    </Box>
  );
};

export default TimeRangeSelector;
