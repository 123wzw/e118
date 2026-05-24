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
  Button
} from '@mui/material';
import VisibilityIcon from '@mui/icons-material/Visibility';

const RootCauseList = ({ 
  results, 
  total, 
  page, 
  pageSize, 
  onPageChange, 
  onPageSizeChange,
  onViewDetail 
}) => {
  const getSeverityColor = (severity) => {
    switch (severity) {
      case 'HIGH': return 'error';
      case 'MEDIUM': return 'warning';
      default: return 'success';
    }
  };

  const formatDate = (dateStr) => {
    if (!dateStr) return '-';
    return new Date(dateStr).toLocaleString('zh-CN');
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

  return (
    <Paper>
      <Box p={2}>
        <Typography variant="h6" gutterBottom>
          根因分析结果
        </Typography>
      </Box>
      <TableContainer>
        <Table>
          <TableHead>
            <TableRow>
              <TableCell>检测时间</TableCell>
              <TableCell>异常类型</TableCell>
              <TableCell>最可能根因</TableCell>
              <TableCell>置信度</TableCell>
              <TableCell>严重程度</TableCell>
              <TableCell>节点数</TableCell>
              <TableCell>关联数</TableCell>
              <TableCell>操作</TableCell>
            </TableRow>
          </TableHead>
          <TableBody>
            {results.length === 0 ? (
              <TableRow>
                <TableCell colSpan={8} align="center">
                  <Typography color="textSecondary">暂无根因分析数据</Typography>
                </TableCell>
              </TableRow>
            ) : (
              results.map((result) => (
                <TableRow key={result.id} hover>
                  <TableCell>{formatDate(result.detectionTime)}</TableCell>
                  <TableCell>
                    <Chip 
                      label={getAnomalyTypeLabel(result.anomalyType)} 
                      size="small"
                      color="primary"
                      variant="outlined"
                    />
                  </TableCell>
                  <TableCell>{result.topRootCause || '-'}</TableCell>
                  <TableCell>
                    {result.topRootCauseConfidence 
                      ? `${(result.topRootCauseConfidence * 100).toFixed(1)}%` 
                      : '-'}
                  </TableCell>
                  <TableCell>
                    <Chip 
                      label={result.topRootCauseSeverity || 'LOW'} 
                      size="small"
                      color={getSeverityColor(result.topRootCauseSeverity)}
                    />
                  </TableCell>
                  <TableCell>{result.nodeCount || 0}</TableCell>
                  <TableCell>{result.relationshipCount || 0}</TableCell>
                  <TableCell>
                    <Button
                      size="small"
                      startIcon={<VisibilityIcon />}
                      onClick={() => onViewDetail(result)}
                    >
                      详情
                    </Button>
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

export default RootCauseList;
