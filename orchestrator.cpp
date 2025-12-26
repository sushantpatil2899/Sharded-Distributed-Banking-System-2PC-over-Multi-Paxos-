#include <grpcpp/grpcpp.h>
#include "messages.pb.h"
#include "messages.grpc.pb.h"
#include <iostream>
#include <sstream>
#include <string>
#include <vector>
#include <fstream>
#include <nlohmann/json.hpp>
#include <thread>
#include <unordered_map>
#include <map>
#include <chrono>
#include <atomic>
#include <algorithm>
#include "logger.h"
#include "db_setup_helper.h"
#include "resharder.h"
#include <unordered_set>
#include <random>

using json = nlohmann::json;
using logLevel = Logger::Level;
using grpc::CompletionQueue;
using namespace std;

class MainOrchestrator
{
public:
    MainOrchestrator(string id, int port, string resourcesFile, string inputCSVFile, string logFile = "orchestrator_log.txt")
        : port_(port),
          resourcesFile_(move(resourcesFile)), inputCSVFile_(move(inputCSVFile)),
          logger_(logFile, {logLevel::INFO, logLevel::ERROR, logLevel::DEBUG, logLevel::MSG_IN, logLevel::MSG_OUT}, Logger::Output::BOTH),
          id_(move(id)) {}

    void run()
    {
        logger_.log(logLevel::INFO, "Starting orchestrator.");

        setUpClusters();
        auto channel = grpc::CreateChannel(host_ + ":" + to_string(5002), grpc::InsecureChannelCredentials());
        unique_ptr<Orchestrator::Stub> stub(Orchestrator::NewStub(channel));
        client_ = {"C1", host_, 5002, move(stub)};

        loadInputCSV();
        this_thread::sleep_for(chrono::seconds(10));

        for (auto &[setNumber, data] : sets_)
        {
            cout<<"setNumber: "+to_string(setNumber)<<", "<<setNumber<<endl;
            logger_.log(logLevel::INFO, "Processing Set " + to_string(setNumber));

            string liveNodesStr;
            for (auto &node : data.live_nodes)
                liveNodesStr += node + " ";
            logger_.log(logLevel::DEBUG, "Live Nodes: " + liveNodesStr);
            vector<Transaction> transactionList;
            for (auto &txn : data.transactions)
            {
                if (txn.isFailureCommand) logger_.log(logLevel::MSG_OUT, "F(" + txn.node_id + ")");
                else if (txn.isRecoveryCommand) logger_.log(logLevel::MSG_OUT, "R(" + txn.node_id + ")");
                else logger_.log(logLevel::MSG_OUT, to_string(txn.sender) + " -> " + to_string(txn.receiver) + " : " + to_string(txn.unit));
            }
            string confirm;
            cout << "Confirm to proceed (Y/N)? ";
            while (true) {
                cin >> confirm;
                if (confirm == "Y" || confirm == "N") break;
                else cout << endl << "Invalid entry! Retry." << endl;
            }

            if (confirm == "Y") {
                manageNodeSetup(setNumber, data.live_nodes);

                broadcastTransactions(setNumber, data.transactions);
            }

            logger_.log(logLevel::INFO, "Prompting user with menu.");
            bool exit = false;
            while (true)
            {
                cout << "MENU: [1] PrintBalance  [2] PrintDB  [3] PrintView  [4] PrintPerformanceMetrics  [5] Proceed with next set [6] PrintReshard [7] Re-Configure System [8] Use Benchmarking [9] EXIT\nEnter choice: ";
                int choice;
                cin >> choice;
                if (choice == 1)
                {
                    int datapoint;
                    cout << endl << "Please enter the datapoint: ";
                    cin >> datapoint;
                    callHelperFunctions("PrintBalance", datapoint);
                }
                else if (choice == 2)
                {
                    callHelperFunctions("PrintDB", 0);
                }
                else if (choice == 3)
                {
                    callHelperFunctions("PrintView", 0);
                }
                else if (choice == 4)
                {
                    callHelperFunctions("PrintPerformanceMetrics", 0);
                }
                else if (choice == 5)
                {
                    break;
                }
                else if (choice == 6)
                {
                    callReshard(setNumber);
                }
                else if (choice == 7)
                {
                    setUpClusters();
                }
                else if (choice == 8)
                {
                    SetData sd;
                    int totalTransactions = 0;
                    cout  << endl << "Please enter total number of transactions (int): " << endl;
                    cin >> totalTransactions;
                    int c = 0;
                    cout << endl << "Please enter total count of live nodes: (int)" << endl;
                    cin >> c;
                    for (int i=0; i<c; i++) {
                        cout << endl << "Enter node (string): ";
                        string node;
                        cin >> node;
                        sd.live_nodes.push_back(node);
                    }
                    int rwp = 0;
                    cout << endl << "Please enter the percentage of read-write transactions (0 - 100): " << endl;
                    cin >> rwp;
                    int isp;
                    cout << endl << "Please enter the percentage of intra-shard transactions (0 - 100): " << endl;
                    cin >> isp;
                    double s;
                    cout << endl << "Please enter the skewness value (0 - 1): " << endl;
                    cin >> s;

                    sd.transactions = generateBenchmarkWorkload(datapointToClusterMapping_, totalTransactions, rwp, isp, s);
                    logger_.log(logLevel::INFO, "Processing Benchmarking Set ");

                    cout << "Confirm to proceed (Y/N)? ";
                    string confirm_in;
                    while (true) {
                        
                        cin >> confirm_in;
                        if (confirm_in == "Y" || confirm_in == "N") break;
                        else {
                            confirm_in.clear();
                            cout << endl << "Invalid entry! Retry." << endl;
                        }
                    }

                    if (confirm_in == "N") continue;
                    
                    manageNodeSetup(11, sd.live_nodes);

                    broadcastTransactions(11, sd.transactions);
                }
                else if (choice == 9)
                {
                    exit = true;
                    break;
                }
                else
                {
                    cout << "\nInvalid entry! Retry.\n";
                }
            }

            if (exit)
                break;
        }

        cout << "Do you wish to proceed with the closure of the server? (Y/N)" << "\n";
        string choice;
        while (true) {
            cin >> choice;
            if (choice == "Y") {
                shutdownAllNodesAndClients();
                break;
            }
            else if (choice == "N") {
                break;
            }
            else cout << "Invalid entry! Retry." << "\n";
        }
    }

private:
    struct Node {
        string id;
        string host;
        int port;
        string cluster_id;
        unique_ptr<Orchestrator::Stub> orchestratorStub;
    };

    struct Cluster {
        string cluster_id;
        unordered_set<string> node_ids;
        int total_nodes = 0;
        int fault_nodes = 0;
        vector<int> datapoint_range;
        string leader_node_id;
        int tpTimeoutMs = 0;
        int tnTimeoutMs = 0;
        int pcTimeoutMs = 0;
    };

    unordered_map<string, Node> nodes_;
    unordered_map<string, Cluster> clusters_;
    atomic<int> oldTotalClusters_{0};
    atomic<int> totalClusters_;
    atomic<int> clusterSize_;
    atomic<int> noOfFaultyNodes_;
    atomic<int> totalDatapoints_;

    struct Client
    {
        string id;
        string host;
        int port;
        unique_ptr<Orchestrator::Stub> orchestratorStub;
    };

    struct SetData
    {
        vector<Transaction> transactions;
        vector<string> live_nodes;
    };

    string id_;
    int port_;
    string host_ = "127.0.0.1";
    string resourcesFile_;
    string inputCSVFile_;
    // unordered_map<string, Node> nodes_;
    Client client_;
    map<int, SetData> sets_;
    Logger logger_;
    CompletionQueue cq_;
    Resharder r;
    unordered_map<int, string> datapointToClusterMapping_;
    int tpTimeoutMs = 0;
    int tnTimeoutMs = 0;
    int pcTimeoutMs = 0;
    int clientTimeoutMs = 0;

    void callReshard(const int& setNumber) {
        auto result = r.computeNewMapping(sets_[setNumber].transactions, totalDatapoints_, datapointToClusterMapping_, oldTotalClusters_, totalClusters_);
        for (const auto& t : result.movedDatapoints) {
            cout << "(" + to_string(get<0>(t)) + ", " + get<1>(t) + ", " + get<2>(t) + ")"<< endl;
        }
        datapointToClusterMapping_.clear();
        datapointToClusterMapping_ = result.newDatapointToClusterMapping;
        for (const auto& p : result.newClusterToDatapoints) {
            clusters_[p.first].datapoint_range.clear();
            clusters_[p.first].datapoint_range = p.second;
            cout << p.first << " : " << p.second.size() << endl;
        }
    }

    NodeSetupRequest buildNodeSetupRequestMessage(const bool& activate_node)
    {
        NodeSetupRequest msg;

        for (const auto& pair : nodes_) {
            const Node& n = pair.second;

            NodeInfo* nodeMsg = msg.add_nodes();
            nodeMsg->set_id(n.id);
            nodeMsg->set_host(n.host);
            nodeMsg->set_port(n.port);
            nodeMsg->set_cluster_id(n.cluster_id);
        }

        for (const auto& pair : clusters_) {
            const Cluster& c = pair.second;

            ClusterInfo* cMsg = msg.add_clusters();

            cMsg->set_cluster_id(c.cluster_id);
            cMsg->set_total_nodes(c.total_nodes);
            cMsg->set_fault_nodes(c.fault_nodes);
            cMsg->set_leader_node_id(c.leader_node_id);

            for (const auto& nid : c.node_ids) {
                cMsg->add_node_ids(nid);
            }

            for (int dp : c.datapoint_range) {
                cMsg->add_datapoint_range(dp);
            }
            cMsg->set_tptimeoutms(tpTimeoutMs);
            cMsg->set_tntimeoutms(tnTimeoutMs);
            cMsg->set_pctimeoutms(pcTimeoutMs);
        }

        ClientInfo* cMsg = msg.mutable_client();
        cMsg->set_id(client_.id);
        cMsg->set_port(client_.port);
        cMsg->set_host(client_.host);
        

        msg.set_total_clusters(totalClusters_.load());
        msg.set_cluster_size(clusterSize_.load());
        msg.set_faulty_nodes(noOfFaultyNodes_.load());
        msg.set_total_datapoints(totalDatapoints_.load());
        msg.set_activate_node(activate_node);

        return msg;
    }

    ClientSetupRequest buildClientSetupRequestMessage()
    {
        ClientSetupRequest client_msg;

        for (const auto& pair : nodes_) {
            const Node& n = pair.second;
            NodeInfo* cnodeMsg = client_msg.add_nodes();
            cnodeMsg->set_id(n.id);
            cnodeMsg->set_host(n.host);
            cnodeMsg->set_port(n.port);
            cnodeMsg->set_cluster_id(n.cluster_id);
        }

        for (const auto& pair : clusters_) {
            const Cluster& c = pair.second;

            ClusterInfo* cCMsg = client_msg.add_clusters();

            cCMsg->set_cluster_id(c.cluster_id);
            cCMsg->set_total_nodes(c.total_nodes);
            cCMsg->set_fault_nodes(c.fault_nodes);
            cCMsg->set_leader_node_id(c.leader_node_id);

            for (const auto& nid : c.node_ids) {
                cCMsg->add_node_ids(nid);
            }

            for (int dp : c.datapoint_range) {
                cCMsg->add_datapoint_range(dp);
            }
        }

        client_msg.set_total_clusters(totalClusters_.load());
        client_msg.set_cluster_size(clusterSize_.load());
        client_msg.set_faulty_nodes(noOfFaultyNodes_.load());
        client_msg.set_total_datapoints(totalDatapoints_.load());
        client_msg.set_clienttimeoutms(clientTimeoutMs);

        return client_msg;
    }

    void setUpClusters() {
        int c;
        cout << "Please enter the total number of clusters (int):"<< endl;
        cin >> c;
        oldTotalClusters_.store(c);
        totalClusters_.store(c);
        while (true) {
            cout << "Please enter the cluster size (int) :"<< endl;
            int k;
            cin >> k;
            int f = (k-1)/2;
            if (f>=1) {
                cout << endl <<"Maximum possible faulty nodes based on the cluster size will be "<< f <<"."<< endl;
                clusterSize_.store(k);
                noOfFaultyNodes_.store(f);
                break;
            }
            else {
                cout << endl << "Invalid cluster size! Retry."<< endl;
            }
        }
        cout << "Please enter the total number of datapoints (int): "<< endl;
        cin >> c;
        totalDatapoints_.store(c);

        cout << "Please enter the Tp timeout in ms (int): "<< endl;
        cin >> tpTimeoutMs;

        cout << "Please enter the 2PC timeout in ms (int): "<< endl;
        cin >> pcTimeoutMs;

        cout << "Please enter the Tn timeout in ms (int): "<< endl;
        cin >> tnTimeoutMs;

        cout << "Please enter the client timeout in ms (int): "<< endl;
        cin >> clientTimeoutMs;
        createClusters();
    }

    void createClusters() {
        nodes_.clear();
        clusters_.clear();
        int totalClusters = totalClusters_.load();
        int clusterSize = clusterSize_.load();
        int faultyNodes = noOfFaultyNodes_.load();
        vector<vector<int>> dataPointRanges = divideDataPoints(totalDatapoints_.load(), totalClusters);
        int n = 1;
        for (int i=1; i<=totalClusters; i++) {
            string cluster_id = "C" + to_string(i);
            unordered_set<string> node_ids;
            for (int j =0; j<clusterSize; j++) {
                string node_id = "n" + to_string(n);
                int port = 5010 + n;
                auto channel = grpc::CreateChannel(host_ + ":" + to_string(port), grpc::InsecureChannelCredentials());
                unique_ptr<Orchestrator::Stub> stub(Orchestrator::NewStub(channel));
                nodes_[node_id] = {node_id, host_, port, cluster_id, move(stub)};
                node_ids.insert(node_id);
                n++;
            }
            clusters_[cluster_id] = {cluster_id, node_ids, clusterSize, faultyNodes, dataPointRanges[i-1], "n"+to_string(1+(i-1)*clusterSize), tpTimeoutMs, tnTimeoutMs, pcTimeoutMs};
            for (const auto& k: dataPointRanges[i-1]) {
                datapointToClusterMapping_[k] = cluster_id;
            }
        }
    }

    vector<vector<int>> divideDataPoints(int total, int clusters) {
        if (clusters <= 0)
            throw invalid_argument("Cluster count must be > 0.");
        if (total < clusters)
            throw invalid_argument("Datapoints must be >= number of clusters.");

        vector<vector<int>> result;
        result.reserve(clusters);

        int base = total / clusters;
        int extra = total % clusters;

        int start = 1;

        for (int i = 0; i < clusters; ++i) {
            int size = base + (extra-- > 0 ? 1 : 0);
            vector<int> group(size);
            iota(group.begin(), group.end(), start);
            result.push_back(std::move(group));
            start += size;
        }

        return result;
    }

    void verifyClusters() {
        for (const auto& clusterPair : clusters_) {
            const Cluster& cluster = clusterPair.second;

            // Print Cluster Details
            cout << "Cluster ID: " << cluster.cluster_id << endl;
            cout << "Total Nodes: " << cluster.total_nodes << endl;
            cout << "Fault Nodes: " << cluster.fault_nodes << endl;
            cout << "Leader Node ID: " << cluster.leader_node_id << endl;
            cout << "Datapoint Range: ";
            for (int dp : cluster.datapoint_range) {
                cout << dp << " ";
            }
            cout << endl;

            // Print Node Details inside the Cluster
            cout << "Nodes in this Cluster: " << endl;
            for (const string& nodeId : cluster.node_ids) {
                const Node& node = nodes_.at(nodeId);  // Retrieve the Node from the nodes_ map using node_id
                cout << "Node ID: " << node.id << endl;
                cout << "Host: " << node.host << endl;
                cout << "Port: " << node.port << endl;
                cout << "Cluster ID: " << node.cluster_id << endl;
                cout << "Orchestrator Stub: " << (node.orchestratorStub ? "Initialized" : "Not Initialized") << endl;
                cout << "-----------------------------" << endl;
            }

            cout << "=============================" << endl;
        }
    }

    void callHelperFunctions(string request_type, int datapoint = 0)
    {
        if (request_type == "PrintBalance") {
            HelperFunctionRequest request;
            request.set_request_type(request_type);
            request.set_datapoint(datapoint);
            string cluster_id = datapointToClusterMapping_[datapoint];
            cout << endl;
            bool first = true;
            for (auto & nodeId : clusters_[cluster_id].node_ids)
            {
                PrintBalanceResponse response;
                grpc::ClientContext context;
                grpc::Status status = nodes_[nodeId].orchestratorStub->CallPrintBalance(&context, request, &response);
                if (status.ok()) {
                    if (first) {
                        first = false;
                        cout << response.node() + " : " + to_string(response.value());
                    }
                    else cout << ", " + response.node() + " : " + to_string(response.value());
                }
            }
            cout << endl;
        }
        else if (request_type == "PrintDB") {
            HelperFunctionRequest request;
            request.set_request_type(request_type);
            vector<string> keys;
            keys.reserve(nodes_.size());

            for (const auto& kv : nodes_) {
                keys.push_back(kv.first);
            }

            sort(keys.begin(), keys.end());

            for (string id : keys) {
                auto& node = nodes_.at(id);
                logger_.log(logLevel::INFO, "Sending helper function to "+id);
                PrintDBResponse response;
                grpc::ClientContext context;
                grpc::Status status = node.orchestratorStub->CallPrintDB(&context, request, &response);
                if (status.ok()) {
                    cout << endl << "Node: " << response.node() << endl;
    
                    if (response.data_updates().empty()) {
                        cout << "  (no data updates)" << endl;
                        continue;
                    }

                    cout << "  Data Updates:\n";

                    vector<pair<int, int>> sorted_updates;
                    sorted_updates.reserve(response.data_updates().size());

                    for (const auto& kv : response.data_updates()) {
                        sorted_updates.emplace_back(kv.first, kv.second);
                    }

                    sort(sorted_updates.begin(), sorted_updates.end(),
                        [](const auto& a, const auto& b) { return a.first < b.first; });

                    for (const auto& kv : sorted_updates) {
                        cout << "    " << kv.first << " → " << kv.second << endl;
                    }
                }
            }
        }
        else if (request_type == "PrintView"){
            HelperFunctionRequest request;
            request.set_request_type(request_type);
            for (auto &[nodeId, node] : nodes_)
            {
                Empty response;
                grpc::ClientContext context;
                grpc::Status status = node.orchestratorStub->CallPrintView(&context, request, &response);
            }
        }
        else if (request_type == "PrintPerformanceMetrics"){
            HelperFunctionRequest request;
            request.set_request_type(request_type);
            Empty response;
            grpc::ClientContext context;
            grpc::Status status = client_.orchestratorStub->CallPerformanceMetrics(&context, request, &response);
        }
    }

    bool shutdownAllNodesAndClients() {
        Empty empty;
        bool result = true;
        for (const auto& [id, node]: nodes_) {
            grpc::ClientContext context;
            grpc::Status status = node.orchestratorStub->SendShutdown(&context, empty, &empty);
        }

        // for (const auto& [id, client]: clients_) {
        //     grpc::ClientContext context;
        //     grpc::Status status = client.orchestratorStub->SendShutdown(&context, empty, &empty);
        //     if (!status.ok()) {
        //         logger_.log(logLevel::INFO, "Unable to kill existing run of client: "+id+".");
        //         result = false;
        //     }
        // }
        grpc::ClientContext context;
        grpc::Status status = client_.orchestratorStub->SendShutdown(&context, empty, &empty);

        string clear_db_files = "rm -f "+ resourcesFile_ + "/node_files/* ;";
        system(clear_db_files.c_str());
        return result;
    }

    inline void launchDetached(const string& cmd, const string& title) {
        string full = "gnome-terminal --title='" + title + "' -- bash -c '" + cmd + ";'";
        system(full.c_str());
    }

    bool launchAllNodesAndClients() {
        for (auto& [id, node] : nodes_) {
            string cmd = resourcesFile_ + "/build/node --id " + id +
                        " --port " + to_string(node.port) +
                        " --cluster " + node.cluster_id +
                        " --dbFile " + resourcesFile_ + "/node_files/" + id + ".db";
            launchDetached(cmd, "Node "+ id);
        }

        // for (auto& [id, client] : clients_) {
        //     string cmd = resourcesFile_ + "/build/client --id " + id +
        //                 " --port " + to_string(client.port) +
        //                 " --configFile " + resourcesFile_ + "/client_files/client_config.json";
        //     launchDetached(cmd, "Client "+ id);
        // }
        string cmd = resourcesFile_ + "/build/client --id " + client_.id +
                    " --port " + to_string(client_.port);
        launchDetached(cmd, "Client "+ client_.id);
        return true;
    }

    bool createDBSetupForEachNode() {
        for (auto& [id, node] : nodes_) {
            if (!setupNodeDatabase(id, resourcesFile_ + "/node_files/", clusters_[node.cluster_id].datapoint_range)) return false;
        }

        return true;
    }
    
    void loadInputCSV()
    {
        ifstream file(inputCSVFile_);
        if (!file.is_open())
        {
            logger_.log(logLevel::ERROR, "Could not open file " + inputCSVFile_);
            return;
        }

        string line;
        getline(file, line);
        int set_no = -1;

        while (getline(file, line))
        {
            string setStr, txnStr, nodesStr;
            size_t pos1 = line.find(',');
            if (pos1 == string::npos)
                continue;
            if (pos1 == 0)
            {
                size_t f_pos = line.find('F', pos1 + 1);
                if (f_pos == string::npos) {
                    size_t r_pos = line.find('R', pos1 + 1);
                    if (r_pos == string::npos) {
                        size_t pos2 = line.find('(', pos1 + 1);
                        if (pos2 == string::npos)
                            continue;
                        size_t pos3 = line.find(')', pos2 + 1);
                        if (pos3 == string::npos)
                            continue;
                        txnStr = line.substr(pos2 + 1, pos3 - pos2 - 1);
                        Transaction txn = parseTransaction(txnStr);
                        sets_[set_no].transactions.push_back(txn);
                    }
                    else {
                        size_t pos2 = line.find('(', pos1 + 1);
                        if (pos2 == string::npos)
                            continue;
                        nodesStr = line.substr(pos2+1, 2);
                        Transaction txn = {0,0,0,false,true,nodesStr};
                        sets_[set_no].transactions.push_back(txn);
                    }
                }
                else {
                    size_t pos2 = line.find('(', pos1 + 1);
                    if (pos2 == string::npos)
                        continue;
                    nodesStr = line.substr(pos2+1, 2);
                    Transaction txn = {0,0,0,true,false,nodesStr};
                    sets_[set_no].transactions.push_back(txn);
                }
            }
            else
            {
                setStr = line.substr(0, pos1);
                size_t f_pos = line.find('F', pos1 + 1);
                size_t pos2, pos3;
                Transaction txn;
                if (f_pos == string::npos) {
                    size_t r_pos = line.find('R', pos1 + 1);
                    if (r_pos == string::npos) {
                        pos2 = line.find('(', pos1 + 1);
                        if (pos2 == string::npos)
                            continue;
                        pos3 = line.find(')', pos2 + 1);
                        if (pos3 == string::npos)
                            continue;
                        txnStr = line.substr(pos2 + 1, pos3 - pos2 - 1);
                        txn = parseTransaction(txnStr);
                    }
                    else {
                        pos2 = line.find('(', pos1 + 1);
                        if (pos2 == string::npos)
                            continue;
                        pos3 = line.find(')', pos2 + 1);
                        if (pos3 == string::npos)
                            continue;
                        nodesStr = trim(line.substr(pos2 + 1, pos3 - pos2 - 1));
                        txn = {0,0,0,false,true,nodesStr};
                    }
                }
                else {
                    pos2 = line.find('(', pos1 + 1);
                    if (pos2 == string::npos)
                        continue;
                    pos3 = line.find(')', pos2 + 1);
                    if (pos3 == string::npos)
                        continue;
                    nodesStr = trim(line.substr(pos2 + 1, pos3 - pos2 - 1));
                    txn = {0,0,0,true,false,nodesStr};
                }
                size_t pos4 = line.find('"', pos3 + 2);
                if (pos4 == string::npos)
                    continue;
                size_t pos5 = line.find('"', pos4 + 1);
                if (pos5 == string::npos)
                    continue;
                nodesStr = line.substr(pos4 + 1, pos5 - pos4 - 1);
                set_no = stoi(trim(setStr));
                vector<string> liveNodes = parseLiveNodes(nodesStr);
                sets_[set_no].transactions.push_back(txn);
                if (sets_[set_no].live_nodes.empty())
                {
                    sets_[set_no].live_nodes = liveNodes;
                }
            }
        }
        logger_.log(logLevel::INFO, "Loaded input CSV.");
    }

    void manageNodeSetup(const int& setNumber, const vector<string> &live_nodes)
    {
        if (setNumber!=1)
        {
            if (!shutdownAllNodesAndClients()) {
                logger_.log(logLevel::INFO, "Unable to kill existing run if any of nodes/clients. Please don't proceed with the next set.");
                // return;
            }
        }

        this_thread::sleep_for(chrono::seconds(2));

        if (!createDBSetupForEachNode()) {
            logger_.log(logLevel::INFO, "Unable to create DB setup. Please don't proceed with the next set.");
            return;
        }

        if (!launchAllNodesAndClients()) {
            logger_.log(logLevel::INFO, "Unable to launch/revive nodes/clients. Please don't proceed with the next set.");
            return;
        }

        this_thread::sleep_for(chrono::seconds(10));

        vector<thread> threads;
        atomic<int> counter{0};

        for (auto &[nodeId, n] : nodes_)
        {
            bool activate = (find(live_nodes.begin(), live_nodes.end(), nodeId) != live_nodes.end());
            threads.emplace_back([&, nodeId, activate]()
                                 {
                NodeSetupRequest request = buildNodeSetupRequestMessage(activate);
                Empty response;
                grpc::ClientContext context;
                grpc::Status status = n.orchestratorStub->ToSetupNode(&context, request, &response);
             });
        }

        threads.emplace_back([&]()
                                 {
            ClientSetupRequest request = buildClientSetupRequestMessage();
            Empty response;
            grpc::ClientContext context;
            grpc::Status status = client_.orchestratorStub->ToSetupClient(&context, request, &response);
        });

        for (auto &t : threads)
            t.join();
        logger_.log(logLevel::INFO, "All nodes setup successfully.");
    }

    void broadcastTransactions(const int &set_number, const vector<Transaction> &transactions)
    {
        TransactionSetRequest request;
        request.set_set_number(set_number);
        for (const auto& t : transactions) {
            Operation* operation = request.add_operations();
            if (t.isFailureCommand) {
                operation->set_type(FAILURE);
                operation->set_node_id(t.node_id);
            }
            else if (t.isRecoveryCommand) {
                operation->set_type(RECOVERY);
                operation->set_node_id(t.node_id);
            }
            else if (t.receiver==0) operation->set_type(READ_ONLY);
            else operation->set_type(READ_WRITE);

            TransactionEntry* te = operation->mutable_transaction();
            te->set_sender(t.sender);
            te->set_receiver(t.receiver);
            te->set_unit(t.unit);
        }
        Empty response;
        grpc::ClientContext context;
        grpc::Status status = client_.orchestratorStub->SendTransactions(&context, request, &response);
    }

    static string trim(const string &s)
    {
        size_t start = s.find_first_not_of(" \t");
        size_t end = s.find_last_not_of(" \t");
        return (start == string::npos) ? "" : s.substr(start, end - start + 1);
    }

    static vector<string> parseLiveNodes(const string &s)
    {
        vector<string> nodes;
        string cleaned = s;
        cleaned.erase(remove(cleaned.begin(), cleaned.end(), '['), cleaned.end());
        cleaned.erase(remove(cleaned.begin(), cleaned.end(), ']'), cleaned.end());
        cleaned.erase(remove(cleaned.begin(), cleaned.end(), '('), cleaned.end());
        cleaned.erase(remove(cleaned.begin(), cleaned.end(), ')'), cleaned.end());

        stringstream ss(cleaned);
        string node;
        while (getline(ss, node, ','))
        {
            nodes.push_back(trim(node));
        }
        return nodes;
    }

    static Transaction parseTransaction(const string &s)
    {
        string cleaned = s;
        cleaned.erase(remove(cleaned.begin(), cleaned.end(), '('), cleaned.end());
        cleaned.erase(remove(cleaned.begin(), cleaned.end(), ')'), cleaned.end());

        stringstream ss(cleaned);
        string sender, receiver, unitStr;
        getline(ss, sender, ',');
        getline(ss, receiver, ',');
        getline(ss, unitStr);
        if (unitStr.empty())
        {
            unitStr = "0";
        }
        if (receiver.empty()) {
            receiver = "0";
        }
        if (sender.empty()) {
            sender = "0";
        }
        return {stoi(trim(sender)), stoi(trim(receiver)), stoi(trim(unitStr)), false, false, ""};
    }

    vector<Transaction> generateBenchmarkWorkload(
            const unordered_map<int, string>& datapointToClusterMapping,
            int total_transactions,
            int read_write_percentage,
            int intra_shard_percentage,
            double skewness
        )
    {
        vector<Transaction> result;
        result.reserve(total_transactions);

        random_device rd;
        mt19937 gen(rd());
        uniform_int_distribution<> unitDist(1, 10);

        // --- Helper for ±2% clamping ---
        auto clampPct = [&](int expected){
            int lo = floor(expected * 0.98);
            int hi = ceil(expected * 1.02);
            lo = max(lo, 0);
            hi = min(hi, total_transactions);
            return make_pair(lo, hi);
        };

        // -----------------------------
        // Build cluster datapoint groups
        // -----------------------------
        unordered_map<string, vector<int>> clusterToDatapoints;
        for (auto& kv : datapointToClusterMapping)
            clusterToDatapoints[kv.second].push_back(kv.first);

        vector<int> allDatapoints;
        for (auto& kv : datapointToClusterMapping)
            allDatapoints.push_back(kv.first);

        // Hot datapoints = 10% from each cluster
        vector<int> hotDatapoints;
        for (auto& kv : clusterToDatapoints) {
            auto vec = kv.second;
            shuffle(vec.begin(), vec.end(), gen);
            int take = max(2, int(vec.size() * 0.1));
            for (int i = 0; i < take; i++)
                hotDatapoints.push_back(vec[i]);
        }

        // -----------------------------
        // Compute category targets
        // -----------------------------
        int expected_RW      = round(total_transactions * (read_write_percentage / 100.0));
        int expected_intra   = round(expected_RW * (intra_shard_percentage / 100.0));
        int expected_hot     = round(total_transactions * skewness);

        auto RW_range    = clampPct(expected_RW);
        auto INTRA_range = clampPct(expected_intra);
        auto HOT_range   = clampPct(expected_hot);

        int RW_total       = expected_RW;
        int RW_intra_total = expected_intra;
        int hot_total      = expected_hot;

        RW_total       = min(max(RW_total, RW_range.first), RW_range.second);
        RW_intra_total = min(max(RW_intra_total, INTRA_range.first), INTRA_range.second);
        hot_total      = min(max(hot_total, HOT_range.first), HOT_range.second);

        int RO_total       = total_transactions - RW_total;
        int RW_cross_total = RW_total - RW_intra_total;
        int cold_total     = total_transactions - hot_total;

        // -----------------------------
        // Lambda helpers
        // -----------------------------
        auto pick = [&](const vector<int>& vec){
            uniform_int_distribution<> dist(0, vec.size()-1);
            return vec[dist(gen)];
        };

        auto pickReceiver = [&](int sender, bool isIntra, bool isHot){
            string cluster = datapointToClusterMapping.at(sender);
            vector<int> pool = isHot ? hotDatapoints : allDatapoints;
            shuffle(pool.begin(), pool.end(), gen);

            for (int dp : pool) {
                if (isIntra  && dp != sender && datapointToClusterMapping.at(dp) == cluster) return dp;
                if (!isIntra && datapointToClusterMapping.at(dp) != cluster) return dp;
            }

            // fallback
            if (isIntra) {
                auto &vec = clusterToDatapoints[cluster];
                int dp = pick(vec);
                while (dp == sender) dp = pick(vec);
                return dp;
            } else {
                int dp = pick(allDatapoints);
                while (datapointToClusterMapping.at(dp) == cluster)
                    dp = pick(allDatapoints);
                return dp;
            }
        };

        // -----------------------------
        // Build exact workloads
        // -----------------------------
        vector<Transaction> temp;

        int hotUsed=0, coldUsed=0;
        int count_RW=0, count_RO=0;
        int count_intra=0, count_cross=0;

        // RO transactions
        for (int i = 0; i < RO_total; i++) {
            int sender = pick(allDatapoints);
            temp.push_back({sender, 0, 0});
            count_RO++;
            coldUsed++;
        }

        // RW intra-shard
        for (int i = 0; i < RW_intra_total; i++) {
            int sender = pick(allDatapoints);
            bool useHot = (hotUsed < hot_total);
            if (useHot) hotUsed++; else coldUsed++;

            int rec = pickReceiver(sender, true, useHot);
            temp.push_back({sender, rec, unitDist(gen)});
            count_RW++; count_intra++;
        }

        // RW cross-shard
        for (int i = 0; i < RW_cross_total; i++) {
            int sender = pick(allDatapoints);
            bool useHot = (hotUsed < hot_total);
            if (useHot) hotUsed++; else coldUsed++;

            int rec = pickReceiver(sender, false, useHot);
            temp.push_back({sender, rec, unitDist(gen)});
            count_RW++; count_cross++;
        }

        shuffle(temp.begin(), temp.end(), gen);
        result = temp;

        // -----------------------------
        // Print statistics
        // -----------------------------
        cout << "======= BENCHMARK STATS =======" << endl;
        cout << "Total: " << total_transactions << endl;

        cout << "RW: " << count_RW << " (" << (100.0 * count_RW / total_transactions) << "%)" << endl;
        cout << "RO: " << count_RO << " (" << (100.0 * count_RO / total_transactions) << "%)" << endl;

        cout << "Intra-shard RW: " << count_intra << " (" << (100.0 * count_intra / count_RW) << "%)" << endl;
        cout << "Cross-shard RW: " << count_cross << " (" << (100.0 * count_cross / count_RW) << "%)" << endl;

        cout << "Hot accesses: " << hotUsed << " (" << (100.0 * hotUsed / total_transactions) << "%)" << endl;
        cout << "Cold accesses: " << coldUsed << " (" << (100.0 * coldUsed / total_transactions) << "%)" << endl;

        cout << "================================" << endl;

        return result;
    }


};

int main(int argc, char *argv[])
{
    int port = -1;
    string id, resourcesFile, inputCSVFile;

    for (int i = 1; i < argc; i++)
    {
        string arg = argv[i];
        if (arg == "--id" && i + 1 < argc)
            id = argv[++i];
        else if (arg == "--port" && i + 1 < argc)
            port = stoi(argv[++i]);
        else if (arg == "--resources" && i + 1 < argc)
            resourcesFile = argv[++i];
        else if (arg == "--inputCSV" && i + 1 < argc)
            inputCSVFile = argv[++i];
    }

    if (id.empty() || port == -1 || resourcesFile.empty() || inputCSVFile.empty())
    {
        cerr << "Usage: ./orchestrator --id <id> --port <port> --resources <file> --inputCSV <file>\n";
        return 1;
    }

    MainOrchestrator orch(id, port, resourcesFile, inputCSVFile);
    orch.run();

    return 0;
}
