import React, { useEffect, useRef, useState, useCallback } from 'react';
import { Box, Typography, Chip, Tooltip } from '@mui/material';

const GraphVisualization = ({ nodes, links, width = 800, height = 500 }) => {
  const canvasRef = useRef(null);
  const [hoveredNode, setHoveredNode] = useState(null);
  const [nodePositions, setNodePositions] = useState([]);

  const getNodeColor = (label) => {
    const colors = {
      'Anomaly': '#f44336',
      'LogSource': '#2196f3',
      'Pattern': '#ff9800',
      'ErrorCluster': '#9c27b0',
      'User': '#4caf50',
      'ROOT_CAUSE_PATTERN': '#e91e63'
    };
    return colors[label] || '#757575';
  };

  const getNodeRadius = (label) => {
    const radii = {
      'Anomaly': 25,
      'LogSource': 20,
      'Pattern': 18,
      'ErrorCluster': 22,
      'User': 15
    };
    return radii[label] || 15;
  };

  const initializePositions = useCallback(() => {
    const centerX = width / 2;
    const centerY = height / 2;
    const radius = Math.min(width, height) / 3;

    const positions = nodes.map((node, index) => {
      if (node.label === 'Anomaly') {
        return { ...node, x: centerX, y: centerY };
      }
      const angle = (2 * Math.PI * index) / Math.max(nodes.length - 1, 1);
      return {
        ...node,
        x: centerX + radius * Math.cos(angle),
        y: centerY + radius * Math.sin(angle)
      };
    });

    return positions;
  }, [nodes, width, height]);

  useEffect(() => {
    if (nodes.length > 0) {
      setNodePositions(initializePositions());
    }
  }, [nodes, initializePositions]);

  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas) return;

    const ctx = canvas.getContext('2d');
    ctx.clearRect(0, 0, width, height);

    links.forEach(link => {
      const sourceNode = nodePositions.find(n => n.id === link.source);
      const targetNode = nodePositions.find(n => n.id === link.target);
      
      if (sourceNode && targetNode) {
        ctx.beginPath();
        ctx.moveTo(sourceNode.x, sourceNode.y);
        ctx.lineTo(targetNode.x, targetNode.y);
        ctx.strokeStyle = 'rgba(150, 150, 150, 0.5)';
        ctx.lineWidth = Math.max(1, link.weight * 2);
        ctx.stroke();
      }
    });

    nodePositions.forEach(node => {
      const radius = getNodeRadius(node.label);
      const color = getNodeColor(node.label);

      ctx.beginPath();
      ctx.arc(node.x, node.y, radius, 0, 2 * Math.PI);
      ctx.fillStyle = hoveredNode?.id === node.id ? color : `${color}cc`;
      ctx.fill();
      ctx.strokeStyle = '#fff';
      ctx.lineWidth = 2;
      ctx.stroke();

      ctx.fillStyle = '#fff';
      ctx.font = 'bold 10px Arial';
      ctx.textAlign = 'center';
      ctx.textBaseline = 'middle';
      
      const displayName = node.name.length > 8 ? node.name.substring(0, 8) + '...' : node.name;
      ctx.fillText(displayName, node.x, node.y);
    });
  }, [nodePositions, links, hoveredNode, width, height]);

  const handleMouseMove = (e) => {
    const canvas = canvasRef.current;
    const rect = canvas.getBoundingClientRect();
    const x = e.clientX - rect.left;
    const y = e.clientY - rect.top;

    let foundNode = null;
    for (const node of nodePositions) {
      const radius = getNodeRadius(node.label);
      const distance = Math.sqrt((x - node.x) ** 2 + (y - node.y) ** 2);
      if (distance <= radius) {
        foundNode = node;
        break;
      }
    }
    setHoveredNode(foundNode);
  };

  return (
    <Box sx={{ position: 'relative' }}>
      <canvas
        ref={canvasRef}
        width={width}
        height={height}
        onMouseMove={handleMouseMove}
        style={{ cursor: hoveredNode ? 'pointer' : 'default' }}
      />
      
      {hoveredNode && (
        <Box
          sx={{
            position: 'absolute',
            top: 10,
            right: 10,
            bgcolor: 'background.paper',
            p: 2,
            borderRadius: 1,
            boxShadow: 2,
            maxWidth: 300
          }}
        >
          <Typography variant="subtitle2" gutterBottom>
            {hoveredNode.name}
          </Typography>
          <Chip
            label={hoveredNode.label}
            size="small"
            sx={{ bgcolor: getNodeColor(hoveredNode.label), color: 'white', mb: 1 }}
          />
          {hoveredNode.properties && Object.entries(hoveredNode.properties).slice(0, 5).map(([key, value]) => (
            <Typography key={key} variant="body2" color="text.secondary">
              {key}: {String(value)}
            </Typography>
          ))}
        </Box>
      )}

      <Box sx={{ display: 'flex', flexWrap: 'wrap', gap: 1, mt: 2 }}>
        {['Anomaly', 'LogSource', 'Pattern', 'ErrorCluster', 'User'].map(label => (
          <Chip
            key={label}
            label={label}
            size="small"
            sx={{ bgcolor: getNodeColor(label), color: 'white' }}
          />
        ))}
      </Box>
    </Box>
  );
};

export default GraphVisualization;
