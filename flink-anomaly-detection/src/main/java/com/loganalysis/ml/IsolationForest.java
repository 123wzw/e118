package com.loganalysis.ml;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.*;

public class IsolationForest implements Serializable {
    private static final Logger LOG = LoggerFactory.getLogger(IsolationForest.class);
    private static final long serialVersionUID = 1L;

    private final int numTrees;
    private final int maxSamples;
    private final int maxDepth;
    private final List<IsolationTree> trees;
    private final Random random;
    private double threshold;

    public IsolationForest(int numTrees, int maxSamples, double threshold) {
        this.numTrees = numTrees;
        this.maxSamples = maxSamples;
        this.maxDepth = (int) Math.ceil(Math.log(Math.max(maxSamples, 2)) / Math.log(2));
        this.trees = new ArrayList<>();
        this.random = new Random(42);
        this.threshold = threshold;
    }

    public void fit(double[][] data) {
        trees.clear();
        int sampleSize = Math.min(maxSamples, data.length);

        for (int i = 0; i < numTrees; i++) {
            double[][] sample = bootstrapSample(data, sampleSize);
            IsolationTree tree = new IsolationTree(maxDepth, random);
            tree.fit(sample);
            trees.add(tree);
        }

        if (data.length > 0) {
            double[] scores = calculateAnomalyScores(data);
            Arrays.sort(scores);
            int index = (int) (scores.length * (1 - threshold));
            this.threshold = scores[Math.min(index, scores.length - 1)];
            LOG.info("Updated anomaly threshold to: {}", this.threshold);
        }
    }

    public double anomalyScore(double[] sample) {
        if (trees.isEmpty()) {
            return 0.0;
        }

        double avgPathLength = 0.0;
        for (IsolationTree tree : trees) {
            avgPathLength += tree.pathLength(sample);
        }
        avgPathLength /= trees.size();

        return normalizeScore(avgPathLength, maxSamples);
    }

    public boolean isAnomaly(double[] sample) {
        return anomalyScore(sample) >= threshold;
    }

    public double getThreshold() {
        return threshold;
    }

    public void setThreshold(double threshold) {
        this.threshold = threshold;
    }

    private double[] calculateAnomalyScores(double[][] data) {
        double[] scores = new double[data.length];
        for (int i = 0; i < data.length; i++) {
            scores[i] = anomalyScore(data[i]);
        }
        return scores;
    }

    private double[][] bootstrapSample(double[][] data, int sampleSize) {
        double[][] sample = new double[sampleSize][];
        for (int i = 0; i < sampleSize; i++) {
            int index = random.nextInt(data.length);
            sample[i] = data[index].clone();
        }
        return sample;
    }

    private double normalizeScore(double avgPathLength, int numSamples) {
        double c = expectedPathLength(numSamples);
        return Math.pow(2, -avgPathLength / c);
    }

    private double expectedPathLength(int n) {
        if (n <= 1) {
            return 0;
        }
        double harmonicNumber = Math.log(n - 1) + 0.5772156649;
        return 2 * harmonicNumber - (2.0 * (n - 1)) / n;
    }

    private static class IsolationTree implements Serializable {
        private static final long serialVersionUID = 1L;
        private final int maxDepth;
        private final Random random;
        private Node root;

        public IsolationTree(int maxDepth, Random random) {
            this.maxDepth = maxDepth;
            this.random = random;
        }

        public void fit(double[][] data) {
            root = buildTree(data, 0);
        }

        private Node buildTree(double[][] data, int depth) {
            if (depth >= maxDepth || data.length <= 1) {
                return new Node(data.length);
            }

            int numFeatures = data[0].length;
            int splitFeature = random.nextInt(numFeatures);

            double minVal = Double.MAX_VALUE;
            double maxVal = Double.MIN_VALUE;
            for (double[] row : data) {
                minVal = Math.min(minVal, row[splitFeature]);
                maxVal = Math.max(maxVal, row[splitFeature]);
            }

            if (minVal == maxVal) {
                return new Node(data.length);
            }

            double splitValue = minVal + random.nextDouble() * (maxVal - minVal);

            List<double[]> leftData = new ArrayList<>();
            List<double[]> rightData = new ArrayList<>();
            for (double[] row : data) {
                if (row[splitFeature] < splitValue) {
                    leftData.add(row);
                } else {
                    rightData.add(row);
                }
            }

            if (leftData.isEmpty() || rightData.isEmpty()) {
                return new Node(data.length);
            }

            Node node = new Node(splitFeature, splitValue);
            node.left = buildTree(leftData.toArray(new double[0][]), depth + 1);
            node.right = buildTree(rightData.toArray(new double[0][]), depth + 1);
            return node;
        }

        public double pathLength(double[] sample) {
            return pathLength(root, sample, 0);
        }

        private double pathLength(Node node, double[] sample, int currentDepth) {
            if (node.isLeaf) {
                return currentDepth + expectedPathLength(node.size);
            }

            if (sample[node.splitFeature] < node.splitValue) {
                return pathLength(node.left, sample, currentDepth + 1);
            } else {
                return pathLength(node.right, sample, currentDepth + 1);
            }
        }

        private double expectedPathLength(int n) {
            if (n <= 1) {
                return 0;
            }
            double harmonicNumber = Math.log(n - 1) + 0.5772156649;
            return 2 * harmonicNumber - (2.0 * (n - 1)) / n;
        }
    }

    private static class Node implements Serializable {
        private static final long serialVersionUID = 1L;
        boolean isLeaf;
        int splitFeature;
        double splitValue;
        int size;
        Node left;
        Node right;

        public Node(int size) {
            this.isLeaf = true;
            this.size = size;
        }

        public Node(int splitFeature, double splitValue) {
            this.isLeaf = false;
            this.splitFeature = splitFeature;
            this.splitValue = splitValue;
        }
    }
}
