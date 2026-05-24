import React, { useState, useEffect } from 'react';
import {
  Box,
  Card,
  CardContent,
  Typography,
  Chip,
  Divider,
  Button,
  Dialog,
  DialogTitle,
  DialogContent,
  Grid,
  LinearProgress,
  List,
  ListItem,
  ListItemText,
  ListItemIcon,
  Accordion,
  AccordionSummary,
  AccordionDetails
} from '@mui/material';
import ExpandMoreIcon from '@mui/icons-material/ExpandMore';
import WarningIcon from '@mui/icons-material/Warning';
import ErrorIcon from '@mui/icons-material/Error';
import InfoIcon from '@mui/icons-material/Info';
import GraphVisualization from './GraphVisualization';
import { fetchGraphData } from '../services/neo4j';

const RootCauseAnalysis = ({ result, onClose, open }) => {
  const [graphData, setGraphData] = useState({ nodes: [], links: [] });
  const [loading, setLoading] = useState(false);

  useEffect(() => {
    if (open && result?.anomalyId) {
      loadGraphData();
    }
  }, [open, result?.anomalyId]);

  const loadGraphData = async () => {
    setLoading(true);
    try {
      const data = await fetchGraphData(result.anomalyId);
      setGraphData(data);
    } catch (error) {
      console.error('Failed to load graph data:', error);
    }
    setLoading(false);
  };

  const getSeverityColor = (severity) => {
    switch (severity) {
      case 'HIGH': return 'error';
      case 'MEDIUM': return 'warning';
      default: return 'success';
    }
  };

  const getConfidenceColor = (confidence) => {
    if (confidence >= 0.7) return '#f44336';
    if (confidence >= 0.4) return '#ff9800';
    return '#4caf50';
  };

  if (!result) return null;

  const sortedRootCauses = result.potentialRootCauses?.sort(
    (a, b) => b.confidence - a.confidence
  ) || [];

  return (
    <Dialog
      open={open}
      onClose={onClose}
      maxWidth="lg"
      fullWidth
      PaperProps={{ sx: { height: '90vh' } }}
    >
      <DialogTitle>
        <Box display="flex" justifyContent="space-between" alignItems="center">
          <Typography variant="h6">根因分析详情</Typography>
          <Button onClick={onClose}>关闭</Button>
        </Box>
      </DialogTitle>
      
      <DialogContent dividers>
        <Grid container spacing={3}>
          <Grid item xs={12} md={6}>
            <Card>
              <CardContent>
                <Typography variant="h6" gutterBottom>
                  异常信息
                </Typography>
                <Box mb={2}>
                  <Chip 
                    label={result.anomalyType || 'UNKNOWN'} 
                    color="primary" 
                    size="small"
                    sx={{ mr: 1 }}
                  />
                  <Chip 
                    label={`异常分数: ${(result.anomalyScore * 100).toFixed(1)}%`}
                    size="small"
                  />
                </Box>
                <Typography variant="body2" color="text.secondary" gutterBottom>
                  检测时间: {new Date(result.detectionTime).toLocaleString('zh-CN')}
                </Typography>
                <Typography variant="body1" paragraph>
                  {result.anomalyDescription}
                </Typography>
              </CardContent>
            </Card>
          </Grid>

          <Grid item xs={12} md={6}>
            <Card>
              <CardContent>
                <Typography variant="h6" gutterBottom>
                  分析摘要
                </Typography>
                <Typography variant="body1" paragraph>
                  {result.analysisSummary || '分析进行中...'}
                </Typography>
                <Divider sx={{ my: 2 }} />
                <Typography variant="subtitle2" gutterBottom>
                  建议操作
                </Typography>
                <Typography variant="body2" color="text.secondary" sx={{ whiteSpace: 'pre-line' }}>
                  {result.recommendedAction || '暂无建议'}
                </Typography>
              </CardContent>
            </Card>
          </Grid>

          <Grid item xs={12}>
            <Card>
              <CardContent>
                <Box display="flex" justifyContent="space-between" alignItems="center" mb={2}>
                  <Typography variant="h6">关联关系图</Typography>
                  <Button 
                    size="small" 
                    onClick={loadGraphData}
                    disabled={loading}
                  >
                    刷新
                  </Button>
                </Box>
                {loading ? (
                  <LinearProgress />
                ) : graphData.nodes.length > 0 ? (
                  <GraphVisualization 
                    nodes={graphData.nodes} 
                    links={graphData.links}
                    width={700}
                    height={400}
                  />
                ) : (
                  <Box textAlign="center" py={4}>
                    <Typography color="text.secondary">
                      暂无图数据
                    </Typography>
                  </Box>
                )}
              </CardContent>
            </Card>
          </Grid>

          <Grid item xs={12}>
            <Card>
              <CardContent>
                <Typography variant="h6" gutterBottom>
                  可能的根因 ({sortedRootCauses.length})
                </Typography>
                <List>
                  {sortedRootCauses.length === 0 ? (
                    <ListItem>
                      <ListItemText primary="未检测到明确的根因" />
                    </ListItem>
                  ) : (
                    sortedRootCauses.slice(0, 5).map((cause, index) => (
                      <Accordion key={index} elevation={0}>
                        <AccordionSummary expandIcon={<ExpandMoreIcon />}>
                          <Box display="flex" alignItems="center" width="100%">
                            <ListItemIcon>
                              {cause.severity === 'HIGH' ? (
                                <ErrorIcon color="error" />
                              ) : cause.severity === 'MEDIUM' ? (
                                <WarningIcon color="warning" />
                              ) : (
                                <InfoIcon color="info" />
                              )}
                            </ListItemIcon>
                            <Box flex={1}>
                              <Typography variant="subtitle1">
                                {cause.nodeName}
                              </Typography>
                              <Box display="flex" alignItems="center" gap={2}>
                                <Box flex={1}>
                                  <LinearProgress
                                    variant="determinate"
                                    value={cause.confidence * 100}
                                    sx={{
                                      height: 8,
                                      borderRadius: 4,
                                      backgroundColor: 'grey.200',
                                      '& .MuiLinearProgress-bar': {
                                        backgroundColor: getConfidenceColor(cause.confidence)
                                      }
                                    }}
                                  />
                                </Box>
                                <Typography variant="body2" color="text.secondary">
                                  {(cause.confidence * 100).toFixed(1)}%
                                </Typography>
                                <Chip 
                                  label={cause.severity} 
                                  size="small"
                                  color={getSeverityColor(cause.severity)}
                                />
                              </Box>
                            </Box>
                          </Box>
                        </AccordionSummary>
                        <AccordionDetails>
                          <Typography variant="body2" color="text.secondary" paragraph>
                            <strong>证据:</strong> {cause.evidence}
                          </Typography>
                          {cause.supportingLogs && cause.supportingLogs.length > 0 && (
                            <>
                              <Typography variant="subtitle2" gutterBottom>
                                相关日志:
                              </Typography>
                              <Box 
                                sx={{ 
                                  bgcolor: 'grey.50', 
                                  p: 2, 
                                  borderRadius: 1,
                                  maxHeight: 150,
                                  overflow: 'auto'
                                }}
                              >
                                {cause.supportingLogs.map((log, i) => (
                                  <Typography key={i} variant="body2" sx={{ fontFamily: 'monospace', mb: 0.5 }}>
                                    • {log}
                                  </Typography>
                                ))}
                              </Box>
                            </>
                          )}
                        </AccordionDetails>
                      </Accordion>
                    ))
                  )}
                </List>
              </CardContent>
            </Card>
          </Grid>
        </Grid>
      </DialogContent>
    </Dialog>
  );
};

export default RootCauseAnalysis;
