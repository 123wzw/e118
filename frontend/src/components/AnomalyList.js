import React from 'react';
import {
  Paper,
  Table,
  TableBody,
  TableCell,
  TableContainer,
  TableHead,
  TableRow,
  TablePagination,
  Chip,
  Typography,
  Box,
  Tooltip
} from '@mui/material';

const AnomalyList = ({ anomalies, total, page, pageSize, onPageChange, onPageSizeChange }) => {
  const getSeverityColor = (severity) => {
    switch (severity) {
      case 'CRITICAL': return 'error';
      case 'HIGH': return 'warning';
      case 'MEDIUM': return 'info';
      default: return 'success';
    }
  };

  const getAnomalyTypeLabel = (type) => {
    const labels = {
      'HIGH_404_ERROR_RATE': '404错误率高',
      'HIGH_5XX_ERROR_RATE': '5xx错误率高',
      'HIGH_RESPONSE_TIME': '响应时间长',
      'TRAFFIC_SPIKE': '流量突增',
      'COMBINED_ANOMALY': '综合异常',
      'NORMAL': '正常'
    };
    return labels[type] || type;
  };

  const formatDate = (dateStr) => {
    if (!dateStr) return '-';
    return new Date(dateStr).toLocaleString('zh-CN');
  };

  return (
    <Paper>
      <Box p={2}>
        <Typography variant="h6" gutterBottom>
          异常事件列表
        </Typography>
      </Box>
      <TableContainer>
        <Table>
          <TableHead>
            <TableRow>
              <TableCell>检测时间</TableCell>
              <TableCell>异常类型</TableCell>
              <TableCell>严重程度</TableCell>
              <TableCell>异常分数</TableCell>
              <TableCell>404错误数</TableCell>
              <TableCell>5xx错误数</TableCell>
              <TableCell>平均响应时间</TableCell>
              <TableCell>描述</TableCell>
            </TableRow>
          </TableHead>
          <TableBody>
            {anomalies.length === 0 ? (
              <TableRow>
                <TableCell colSpan={8} align="center">
                  <Typography color="textSecondary">暂无异常数据</Typography>
                </TableCell>
              </TableRow>
            ) : (
              anomalies.map((anomaly) => (
                <TableRow key={anomaly.id} hover>
                  <TableCell>{formatDate(anomaly.detectionTime)}</TableCell>
                  <TableCell>
                    <Chip 
                      label={getAnomalyTypeLabel(anomaly.anomalyType)} 
                      size="small"
                      color="primary"
                      variant="outlined"
                    />
                  </TableCell>
                  <TableCell>
                    <Chip 
                      label={anomaly.severity || 'LOW'} 
                      size="small"
                      color={getSeverityColor(anomaly.severity)}
                    />
                  </TableCell>
                  <TableCell>
                    <Tooltip title={`阈值: ${(anomaly.threshold * 100).toFixed(1)}%`}>
                      <span>{(anomaly.anomalyScore * 100).toFixed(1)}%</span>
                    </Tooltip>
                  </TableCell>
                  <TableCell>{anomaly.error404Count}</TableCell>
                  <TableCell>{anomaly.error5xxCount}</TableCell>
                  <TableCell>{anomaly.avgResponseTime?.toFixed(3)}s</TableCell>
                  <TableCell>
                    <Tooltip title={anomaly.description}>
                      <span style={{ 
                        display: 'block',
                        maxWidth: '200px',
                        overflow: 'hidden',
                        textOverflow: 'ellipsis',
                        whiteSpace: 'nowrap'
                      }}>
                        {anomaly.description}
                      </span>
                    </Tooltip>
                  </TableCell>
                </TableRow>
              ))
            )}
          </TableBody>
        </Table>
      </TableContainer>
      <TablePagination
        component="div"
        count={total}
        page={page}
        onPageChange={onPageChange}
        rowsPerPage={pageSize}
        onRowsPerPageChange={onPageSizeChange}
        labelRowsPerPage="每页显示"
        labelDisplayedRows={({ from, to, count }) => `${from}-${to} 共 ${count} 条`}
      />
    </Paper>
  );
};

export default AnomalyList;
