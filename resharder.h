#pragma once

#include <vector>
#include <string>
#include <unordered_map>
#include <tuple>
#include <algorithm>
#include <numeric>
#include <random>

using namespace std;

struct Transaction
{
    int sender;
    int receiver;
    int unit;
    bool isFailureCommand = false;
    bool isRecoveryCommand = false;
    string node_id = "";
};

class Resharder {
public:

    struct Result {
        unordered_map<string, vector<int>> newClusterToDatapoints;
        unordered_map<int, string> newDatapointToClusterMapping;
        vector<tuple<int, string, string>> movedDatapoints;
    };


    Result computeNewMapping(
        const vector<Transaction>& txns,
        int totalClients,
        const unordered_map<int, string>& oldMapping,
        int oldNumClusters,
        int newNumClusters
    ) {

        cout << "Received Inputs: " << endl;
        cout << "oldNumClusters: " << oldNumClusters << endl;
        cout << "newNumClusters: " << newNumClusters << endl;
        int N = totalClients;

        vector<vector<pair<int,int>>> adj(N + 1);
        buildGraph(txns, adj);

        vector<string> newClusterNames = generateClusterNames(newNumClusters);

        unordered_map<string,int> oldToNewCluster;
        buildOldToNewClusterMapping(
            oldNumClusters, newNumClusters, oldToNewCluster
        );

        vector<int> part(N + 1, 0);
        vector<int> size(newNumClusters, 0);
        initializeFromOldMapping(
            oldMapping, part, size, oldToNewCluster, newNumClusters
        );

        improvePartition(part, size, adj, newNumClusters, N);

        return buildResults(
            part, oldMapping, newClusterNames, newNumClusters
        );
    }

private:


    void buildGraph(
        const vector<Transaction>& txns,
        vector<vector<pair<int,int>>>& adj
    ) {
        for (const auto& t : txns) {
            if (t.isFailureCommand || t.isRecoveryCommand || t.receiver==0) continue;
            int u = t.sender;
            int v = t.receiver;
            int w = 1;
            adj[u].push_back({v, w});
            adj[v].push_back({u, w});
        }
    }

    vector<string> generateClusterNames(int K) {
        vector<string> names;
        names.reserve(K);
        for (int i = 1; i <= K; ++i)
            names.push_back("C" + to_string(i));
        return names;
    }

    void buildOldToNewClusterMapping(
        int oldK,
        int newK,
        unordered_map<string,int>& oldToNew
    ) {
        if (oldK == newK) {
            for (int i = 1; i <= oldK; ++i) {
                oldToNew["C" + to_string(i)] = i - 1;
            }
            return;
        }

        if (oldK > newK) {
            for (int i = 1; i <= oldK; ++i) {
                int newId = (i - 1) % newK;
                oldToNew["C" + to_string(i)] = newId;
            }
        } else {
            for (int i = 1; i <= oldK; ++i) {
                oldToNew["C" + to_string(i)] = i - 1;
            }
        }
    }

    void initializeFromOldMapping(
        const unordered_map<int, string>& oldMap,
        vector<int>& part,
        vector<int>& size,
        const unordered_map<string,int>& oldToNew,
        int newK
    ) {
        for (const auto& kv : oldMap) {
            int dp = kv.first;
            const string& oldC = kv.second;

            auto it = oldToNew.find(oldC);

            int newId = 0;
            if (it != oldToNew.end()) {
                newId = it->second;
            } else {
                newId = 0;
            }

            part[dp] = newId;
            size[newId]++;
        }
    }

    long long deltaMove(
        int v,
        int from,
        int to,
        const vector<int>& part,
        const vector<vector<pair<int,int>>>& adj
    ) {
        long long before = 0;
        long long after = 0;

        for (const auto& p : adj[v]) {
            int u = p.first;
            int w = p.second;
            int pu = part[u];

            if (pu != from) before += w;
            if (pu != to)   after  += w;
        }
        return before - after;
    }

    void improvePartition(
        vector<int>& part,
        vector<int>& size,
        const vector<vector<pair<int,int>>>& adj,
        int K,
        int N
    ) {
        random_device rd;
        mt19937 rng(rd());

        int ideal = N / K;
        int maxSize = static_cast<int>(ideal * 1.1);
        int minSize = static_cast<int>(ideal * 0.9);

        bool improved = true;
        int pass = 0;
        const int maxPasses = 8;

        while (improved && pass < maxPasses) {
            improved = false;
            pass++;

            vector<int> order(N + 1);
            iota(order.begin(), order.end(), 0);
            shuffle(order.begin() + 1, order.end(), rng);

            for (int v : order) {
                if (v == 0) continue;

                int from = part[v];
                long long bestGain = 0;
                int bestTo = from;

                for (int to = 0; to < K; ++to) {
                    if (to == from) continue;

                    if (size[to] + 1 > maxSize) continue;
                    if (size[from] - 1 < minSize) continue;

                    long long gain = deltaMove(v, from, to, part, adj);

                    if (gain > bestGain) {
                        bestGain = gain;
                        bestTo = to;
                    }
                }

                if (bestTo != from) {
                    part[v] = bestTo;
                    size[from]--;
                    size[bestTo]++;
                    improved = true;
                }
            }
        }
    }

    Result buildResults(
        const vector<int>& part,
        const unordered_map<int, string>& oldMapping,
        const vector<string>& clusterNames,
        int newK
    ) {
        Result result;

        for (int i = 0; i < newK; ++i) {
            result.newClusterToDatapoints[clusterNames[i]] = vector<int>();
        }

        for (size_t dp = 1; dp < part.size(); ++dp) {
            string cname = clusterNames[part[dp]];
            result.newClusterToDatapoints[cname].push_back(static_cast<int>(dp));
            result.newDatapointToClusterMapping[dp] = cname;
        }

        for (const auto& kv : oldMapping) {
            int dp = kv.first;
            const string& oldC = kv.second;
            const string& newC = result.newDatapointToClusterMapping[dp];

            if (oldC != newC) {
                result.movedDatapoints.emplace_back(dp, oldC, newC);
            }
        }
        return result;
    }
};

