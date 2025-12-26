#include <grpcpp/grpcpp.h>
#include <google/protobuf/repeated_field.h>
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
#include <atomic>
#include <algorithm>
#include <chrono>
#include "logger.h"
#include "threadpool.h"
#include <future>
#include <random>
#include <execinfo.h>
#include <signal.h>
#include <cstdint>
#include <deque>
#include <condition_variable>

static void crash_handler(int sig) {
    void* arr[32];
    int n = backtrace(arr, 32);
    fprintf(stderr, "\n[CRASH] signal %d\n", sig);
    backtrace_symbols_fd(arr, n, STDERR_FILENO);
    _Exit(128 + sig);
}

using std::atomic;
using std::max;
using std::cerr;
using std::chrono::seconds;
using std::chrono::milliseconds;
using std::chrono::system_clock;
using std::chrono::time_point_cast;
using std::chrono::duration_cast;
using std::chrono::microseconds;
using std::chrono::high_resolution_clock;
using std::cout;
using std::endl;
using std::ifstream;
using std::lock_guard;
using std::map;
using std::move;
using std::mutex;
using std::string;
using std::thread;
using std::to_string;
using std::unique_ptr;
using std::shared_ptr;
using std::make_shared;
using std::unordered_map;
using std::unordered_set;
using std::vector;
using std::future;
using json = nlohmann::json;
using logLevel = Logger::Level;
using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::Status;
using grpc::CompletionQueue;
using std::this_thread::sleep_for;
using std::stoi;
using std::future;
using std::launch;
using std::async;
using std::size_t;
using std::hash;
using std::uint64_t;
using std::condition_variable;
using std::deque;

namespace std {
    template<>
    struct hash<std::pair<int, long long>> {
        size_t operator()(const std::pair<int, long long>& p) const noexcept {
            size_t h1 = std::hash<int>()(p.first);
            size_t h2 = std::hash<long long>()(p.second);
            return h1 ^ (h2 << 1);
        }
    };
}

class MainClient {
public:
    MainClient(string id, int port, string logFile)
        : port_(port),
          logger_(logFile,{logLevel::INFO, logLevel::ERROR, logLevel::DEBUG, logLevel::MSG_IN, logLevel::MSG_OUT}, Logger::Output::FILE),
          id_(move(id)),
          retryThread_(thread(&MainClient::retryLoop, this)) {
            for (int i = 0; i < 8; i++) {
                cqThreads_.emplace_back(&MainClient::ProcessCompletions, this);
            }
          } 

    void run() {

        logger_.log(logLevel::INFO, "[Func: run] ENTER - Starting client main execution.");
        runServer();
        clientThread_.join();
        logger_.log(logLevel::INFO, "[Func: run] EXIT - Client thread joined, shutting down.");
    }

    ~MainClient() {
        logger_.log(logLevel::INFO, "[Func: ~MainClient] ENTER - Cleaning up client resources.");
        for (auto &kv : nodes_) {
            Node &node = kv.second;
            {
                std::lock_guard<std::mutex> lk(node.streamQueueMx);
                node.streamRunning = false;
            }
            node.streamQueueCv.notify_all();
            if (node.streamThread.joinable())
                node.streamThread.join();
        }
        if (server_) {
            logger_.log(logLevel::DEBUG, "[Func: ~MainClient] ACTION - Shutting down gRPC server.");
            server_->Shutdown();
        }
        running_.store(false);
        if (retryThread_.joinable()) retryThread_.join();
        cq_.Shutdown();
        logger_.log(logLevel::DEBUG, "[Func: ~MainClient] ACTION - Completion queue shut down.");
        for (auto &t : cqThreads_) {
            if (t.joinable()) t.join();
        }
        if (clientThread_.joinable()) {
            logger_.log(logLevel::DEBUG, "[Func: ~MainClient] ACTION - Joining client thread.");
            clientThread_.join();
        }
        logger_.log(logLevel::INFO, "[Func: ~MainClient] EXIT - Client shutdown complete.");
    }

private:
    struct Node
    {
        string id;
        string host;
        int port;
        string cluster_id;
        vector<unique_ptr<NodeService::Stub>> nodeStubs;
        thread streamThread;
        mutex streamQueueMx;
        condition_variable streamQueueCv;
        deque<Request> streamQueue;
        bool streamRunning = false;
    };

    struct Cluster {
        string cluster_id;
        unordered_set<string> node_ids;
        int total_nodes = 0;
        int fault_nodes = 0;
        vector<int> datapoint_range;
        string leader_node_id;
    };

    class OrchestratorServiceImpl final : public ::Orchestrator::Service {

    public:
        OrchestratorServiceImpl(Logger& logger, MainClient& orig) : logger_(logger), clientOrig(orig){}
        grpc::Status ToSetupClient(grpc::ServerContext *context,
                                            const ClientSetupRequest *request,
                                            Empty *response) override
        {
            logger_.log(logLevel::INFO, "[Func: ToSetupClient] ENTER - Received ClientSetupRequest from orchestrator.");
            logger_.log(logLevel::MSG_IN, "[RPC: ToSetupClient] - "+request->DebugString());
            clientOrig.consumeClientSetupRequest(*request);
            logger_.log(logLevel::INFO, "[Func: ToSetupClient] EXIT - Client setup request processed successfully.");
            return grpc::Status::OK;
        }

        grpc::Status SendTransactions(grpc::ServerContext* context,
                          const TransactionSetRequest* request,
                          Empty* response) override {
            logger_.log(logLevel::INFO, "[Func: OrchestratorServiceImpl::SendTransactions] ENTER - set_number=" + to_string(request->set_number()));
            for (const auto& txn : request->operations()) {
                clientOrig.setOfOperations[request->set_number()].push_back(make_shared<Operation>(txn));
            }
            logger_.log(logLevel::DEBUG, "[Func: OrchestratorServiceImpl::SendTransactions] STATE - Enqueued " + to_string(request->operations_size()) + " transactions for set " + to_string(request->set_number()));
            thread(&MainClient::handleTransactionsThread, &clientOrig, request->set_number()).detach();
            logger_.log(logLevel::INFO, "[Func: OrchestratorServiceImpl::SendTransactions] EXIT - Handler thread detached for set " + to_string(request->set_number()));
            return grpc::Status::OK;
        }

        grpc::Status SendShutdown(grpc::ServerContext *context,
                                            const Empty *request,
                                            Empty *response) override
        {
            logger_.log(logLevel::INFO, "[Func: SendShutdown] ENTER - Received Client Shutdown from orchestrator.");
            thread([this]() {
                clientOrig.stopServer();
                exit(0);
            }).detach();
            return grpc::Status::OK;
        }
        
        grpc::Status CallPerformanceMetrics(grpc::ServerContext *context,
                                            const HelperFunctionRequest *request,
                                            Empty *response) override
        {
            logger_.log(logLevel::INFO, "[Func: CallPerformanceMetrics] ENTER - Received CallPerformanceMetrics request from orchestrator.");
            if (request->request_type()=="PrintPerformanceMetrics") {
                long long startUs = clientOrig.globalStartUs_.load();
                long long endUs   = clientOrig.globalEndUs_.load();

                double durationSec = (endUs - startUs) / 1'000'000.0;

                long long completed = clientOrig.completedTxns_;

                double avgLatencyUs = completed ? (clientOrig.totalLatencyUs_ / completed) : 0.0;
                double throughput = completed ? (completed / durationSec) : 0.0;

                logger_.log(logLevel::INFO, "================ METRICS ================", true);
                logger_.log(logLevel::INFO, "Completed Transactions = " + to_string(completed), true);
                logger_.log(logLevel::INFO, "Duration (sec) = " + to_string(durationSec), true);
                logger_.log(logLevel::INFO, "Average Latency (us) = " + to_string(avgLatencyUs), true);
                logger_.log(logLevel::INFO, "Min Latency (us) = " + to_string(clientOrig.minLatencyUs_), true);
                logger_.log(logLevel::INFO, "Max Latency (us) = " + to_string(clientOrig.maxLatencyUs_), true);
                logger_.log(logLevel::INFO, "Throughput (txn/sec) = " + to_string(throughput), true);
                logger_.log(logLevel::INFO, "==========================================", true);
            }
            logger_.log(logLevel::INFO, "[Func: CallPerformanceMetrics] EXIT - CallPerformanceMetrics request processed successfully.");
            return grpc::Status::OK;
        }

    private:
        Logger& logger_;
        MainClient& clientOrig;
    };

    class NodeServiceImpl final : public ::NodeService::Service {
    public:
        NodeServiceImpl(Logger& logger, MainClient& orig) : logger_(logger), clientOrig(orig){}
        grpc::Status SendReply(grpc::ServerContext* context,
                          const Reply* request,
                          Empty* response) override {
            logger_.log(logLevel::INFO, "[Func: NodeServiceImpl::SendReply] ENTER - from node=" + request->node());
            logger_.log(logLevel::INFO, "timestamp: "+to_string(request->timestamp()));
            clientOrig.handleReply(*request);
            logger_.log(logLevel::INFO, "[Func: NodeServiceImpl::SendReply] EXIT - Reply handled for ts=" + to_string(request->timestamp()));
            return grpc::Status::OK;
        }

    private:
        Logger& logger_;
        MainClient& clientOrig;
    };

    string id_;
    int port_;

    unordered_map<string, Node> nodes_;
    unordered_map<string, Cluster> clusters_;
    unordered_map<int, string> datapointToClusterMapping_;
    unordered_map<int, vector<shared_ptr<Operation>>> setOfOperations;
    atomic<int> totalClusters_, clusterSize_, noOfFaultyNodes_, totalDatapoints_;
    Logger logger_;
    OrchestratorServiceImpl orchestratorService_{logger_, *this};
    NodeServiceImpl nodeService_{logger_, *this};
    unique_ptr<grpc::Server> server_;
    CompletionQueue cq_;
    thread clientThread_;
    vector<thread> cqThreads_;
    ThreadPool threadPool_{64};

    struct PendingRequest {
        shared_ptr<Request> request;
        shared_ptr<Reply> reply;
        atomic<bool> completed{false};
        long long timestamp;
        mutex mtx;
		long long start_us = 0;
		long long end_us = 0;  

        long long next_retry_ts = 0; // ms timestamp for next retry
    };
	mutex metricsMx_;
	long long totalLatencyUs_ = 0;
	long long maxLatencyUs_ = 0;
	long long minLatencyUs_ = LLONG_MAX;
	long long completedTxns_ = 0;

	atomic<long long> globalStartUs_{0};
	atomic<long long> globalEndUs_{0};
    unordered_map<pair<int, long long>, shared_ptr<PendingRequest>> pending_;
    struct AsyncClientCall {
        Empty reply;
        grpc::ClientContext context;
        grpc::Status status;
        unique_ptr<grpc::ClientAsyncResponseReader<Empty>> response_reader;
    };
    mutex pendingMx_;
    thread retryThread_;
    atomic<bool> running_{true};
    int retryIntervalMs_;
    atomic<int> transactionId_{0};
    struct StreamWriteTag {
        int sender;
        uint64_t timestamp;
    };

    void ProcessCompletions() {
        logger_.log(logLevel::INFO, "[Func: ProcessCompletions] ENTER");

        void *tag;
        bool ok;

        while (cq_.Next(&tag, &ok)) {
            if (!tag) {
                continue;
            }
            auto *wtag = static_cast<StreamWriteTag*>(tag);

            volatile bool consume_ok = ok;

            delete wtag;
        }

        logger_.log(logLevel::INFO, "[Func: ProcessCompletions] EXIT");
    }

    void handleTransactionsThread(int setNumber)
    {
        logger_.log(logLevel::INFO, "[Func: handleTransactionsThread] ENTER - setNumber=" + to_string(setNumber));
        for (const auto& o : setOfOperations[setNumber]) {
            if (o->type()==FAILURE || o->type()==RECOVERY) sleep_for(milliseconds(100));
            threadPool_.enqueue([this, set_number = setNumber, operation = o]() {
                handleTransaction(set_number, operation);
            });
            if (o->type()==FAILURE || o->type()==RECOVERY) sleep_for(milliseconds(10));

        }
        logger_.log(logLevel::INFO, "[Func: handleTransactionsThread] EXIT - Async task launched for set " + to_string(setNumber));
    }

    void consumeClientSetupRequest(const ClientSetupRequest& req) {
        logger_.log(logLevel::INFO, "[Func: consumeClientSetupRequest] ENTER - Starting setting up the node configurations. ");
        nodes_.clear();
        clusters_.clear();

        totalClusters_.store(req.total_clusters());
        clusterSize_.store(req.cluster_size());
        noOfFaultyNodes_.store(req.faulty_nodes());
        totalDatapoints_.store(req.total_datapoints());
        retryIntervalMs_ = req.clienttimeoutms();

        for (const auto& nMsg : req.nodes()) {

            Node &node = nodes_[nMsg.id()];
            node.id = nMsg.id();
            node.host = nMsg.host();
            node.port = nMsg.port();
            node.cluster_id = nMsg.cluster_id();
            for (int i = 0; i < 4; i++) {
                auto channel = grpc::CreateChannel(
                    nMsg.host() + ":" + to_string(nMsg.port()),
                    grpc::InsecureChannelCredentials()
                );
                node.nodeStubs.push_back(NodeService::NewStub(channel));
            }
            node.streamRunning = true;
            node.streamThread = thread([this, nid = node.id]() {
                auto &nodeRef = nodes_.at(nid);
                auto &stub = *nodeRef.nodeStubs[0]; 

                while (true) {
                    grpc::ClientContext ctx;
                    Empty response;
                    
                    unique_ptr<grpc::ClientWriter<Request>> writer =
                        stub.SendRequestStream(&ctx, &response);

                    while (true) {
                        Request req;

                        {
                            unique_lock<mutex> lk(nodeRef.streamQueueMx);

                            nodeRef.streamQueueCv.wait(lk, [&]{
                                return !nodeRef.streamQueue.empty() || !nodeRef.streamRunning;
                            });

                            logger_.log(logLevel::ERROR,
                                "[Streaming] CV notified " + nid);
                            if (!nodeRef.streamRunning && nodeRef.streamQueue.empty()) {
                                writer->WritesDone();
                                writer->Finish();
                                return;
                            }

                            req = move(nodeRef.streamQueue.front());
                            nodeRef.streamQueue.pop_front();
                        }

                        if (!writer->Write(req)) {
                            logger_.log(logLevel::ERROR,
                                "[Streaming] Write failed on node " + nid + ". Recreating stream...");

                            writer->WritesDone();
                            grpc::Status oldStatus = writer->Finish();
                            break;
                        }
                        logger_.log(logLevel::ERROR,
                                "[Streaming] Write success on node " + nid + ". Request: " + req.DebugString());
                    }
                }
            });

            // nodes_[node.id] = move(node);
        }


        for (const auto& cMsg : req.clusters()) {
            Cluster cluster;
            cluster.cluster_id = cMsg.cluster_id();
            cluster.total_nodes = cMsg.total_nodes();
            cluster.fault_nodes = cMsg.fault_nodes();
            cluster.leader_node_id = cMsg.leader_node_id();

            for (const auto& nid : cMsg.node_ids()) {
                cluster.node_ids.insert(nid);
            }

            cluster.datapoint_range.reserve(cMsg.datapoint_range_size());
            for (int dp : cMsg.datapoint_range()) {
                cluster.datapoint_range.push_back(dp);
                datapointToClusterMapping_[dp] = cMsg.cluster_id();
            }

            clusters_[cluster.cluster_id] = move(cluster);
        }

        logger_.log(logLevel::INFO, "[Func: consumeClientSetupRequest]");
        verifyClusters();
    }

    void verifyClusters() {
        for (const auto& clusterPair : clusters_) {
            const Cluster& cluster = clusterPair.second;

            cout << "Cluster ID: " << cluster.cluster_id << endl;
            cout << "Total Nodes: " << cluster.total_nodes << endl;
            cout << "Fault Nodes: " << cluster.fault_nodes << endl;
            cout << "Leader Node ID: " << cluster.leader_node_id << endl;
            cout << "Datapoint Range: ";
            for (int dp : cluster.datapoint_range) {
                cout << dp << " ";
            }
            cout << endl;

            cout << "Nodes in this Cluster: " << endl;
            for (const string& nodeId : cluster.node_ids) {
                if (nodeId == id_) continue;
                const Node& node = nodes_.at(nodeId);
                cout << "Node ID: " << node.id << endl;
                cout << "Host: " << node.host << endl;
                cout << "Port: " << node.port << endl;
                cout << "Cluster ID: " << node.cluster_id << endl;
                // cout << "Node Stub: " << (node.nodeStub ? "Initialized" : "Not Initialized") << endl;
                cout << "-----------------------------" << endl;
            }

            cout << "=============================" << endl;
        }

        cout << "Datapoints mapping: " << endl;
        for (const auto& mapping : datapointToClusterMapping_) {
            cout << "Key: " << mapping.first << " Cluster: " << mapping.second << endl;
        }
    }

    void runServer() {
        string server_address("0.0.0.0:" + to_string(port_));

        grpc::ServerBuilder builder;
        builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
        builder.RegisterService(&orchestratorService_);
        builder.RegisterService(&nodeService_);
        server_ = builder.BuildAndStart();
        logger_.log(logLevel::INFO, "Client "+id_+" listening on " + server_address);
        clientThread_ = thread([this]() { server_->Wait(); });
        sleep_for(seconds(5));
        logger_.log(logLevel::DEBUG, "[Func: runServer] STATE - Server started, worker thread detached.");
    }

    void stopServer() {
        logger_.log(logLevel::INFO, "[Func: stopServer] ENTER - Cleaning up client resources.");
        for (auto &kv : nodes_) {
            Node &node = kv.second;
            {
                std::lock_guard<std::mutex> lk(node.streamQueueMx);
                node.streamRunning = false;
            }
            node.streamQueueCv.notify_all();
            if (node.streamThread.joinable())
                node.streamThread.join();
        }
        if (server_) {
            logger_.log(logLevel::DEBUG, "[Func: ~MainClient] ACTION - Shutting down gRPC server.");
            server_->Shutdown();
        }
        running_.store(false);
        if (retryThread_.joinable()) retryThread_.join();
        cq_.Shutdown();
        logger_.log(logLevel::DEBUG, "[Func: stopServer] ACTION - Completion queue shut down.");
        for (auto &t : cqThreads_) {
            if (t.joinable()) t.join();
        }
        if (clientThread_.joinable()) {
            logger_.log(logLevel::DEBUG, "[Func: stopServer] ACTION - Joining client thread.");
            clientThread_.join();
        }
        logger_.log(logLevel::INFO, "[Func: stopServer] EXIT - Client shutdown complete.");
    }

    void retryLoop() {
        // logger_.log(logLevel::INFO, "[retryLoop] ENTER");

        while (running_.load()) {
            long long now = getCurrentTimestampMs();
            // vector<pair<int,long long>> due;
            vector<shared_ptr<Request>> due;

            {
                lock_guard<mutex> lock(pendingMx_);
                for (auto& it : pending_) {
                    auto& pr = it.second;
                    if (!pr->completed && pr->next_retry_ts != 0 && pr->next_retry_ts <= now) {
                        // due.push_back(it.first);
                        // if (pr->request->operation().type()==READ_ONLY) pr->request->operation().set_type(READ_PROMOTED_TO_READ_WRITE);
                        due.push_back(pr->request);
                    }
                }
            }

            for (auto& key : due) {
                // shared_ptr<PendingRequest> pr;
                // {
                //     lock_guard<mutex> lock(pendingMx_);
                //     pr = pending_[key];
                //     pr->next_retry_ts = now + retryIntervalMs_;
                // }

                // if (pr->completed) continue;

                // const Request& r = *pr->request;
                const Request& r = *key;
                logger_.log(logLevel::INFO,
                    "[retryLoop] RETRY sender=" + to_string(r.operation().transaction().sender()) +
                    " ts=" + to_string(r.timestamp()));
                
                broadcastTransaction(r, datapointToClusterMapping_[r.operation().transaction().sender()]);
            }

            this_thread::sleep_for(milliseconds(20));
        }

        // logger_.log(logLevel::INFO, "[retryLoop] EXIT");
    }

    void sendAsync(Request request, const string& node_id) {
        // logger_.log(logLevel::INFO, "[Func: SendAsync] ENTER - ts=" + to_string(request.timestamp()) + ", sender=" + to_string(request.operation().transaction().sender()));
		shared_ptr<PendingRequest> pr;
        if (request.operation().type()!=FAILURE && request.operation().type()!=RECOVERY) {
            auto key = make_pair(request.operation().transaction().sender(), request.timestamp());
            {
                lock_guard<mutex> lk(pendingMx_);
                auto it = pending_.find(key);
                if (it != pending_.end()) pr = it->second;
            }
        }
		
        auto* call = new AsyncClientCall;
        if (pr) {
            pr->start_us = nowUs();
            long long expected = 0;
            globalStartUs_.compare_exchange_strong(expected, pr->start_us);
        }
    
        auto &node = nodes_[node_id];
        {
            lock_guard<mutex> lk(node.streamQueueMx);
            node.streamQueue.push_back(move(request));
        }
        node.streamQueueCv.notify_one();
        logger_.log(logLevel::DEBUG, "[Func: SendAsync] EXIT - Sent to Node " + node_id);
    }

    void broadcastTransaction(Request request, const string& cluster_id) {
        logger_.log(logLevel::INFO, "[Func: BroadcastTransaction] ENTER - Request: "+request.DebugString());
        for (auto& n : clusters_[cluster_id].node_ids) {
            auto &node = nodes_[n];
            {
                lock_guard<mutex> lk(node.streamQueueMx);
                logger_.log(logLevel::INFO, "[Func: BroadcastTransaction] Sending to Node " + n);
                node.streamQueue.push_back(request);
            }
            node.streamQueueCv.notify_one();
        }
        // logger_.log(logLevel::INFO, "[Func: BroadcastTransaction] EXIT - request sent to " + to_string(clusters_[cluster_id].node_ids.size()) + " nodes.");
    }

    void handleReply(const Reply& reply) {
        long long recvUs = nowUs();
        // logger_.log(logLevel::INFO, "[handleReply] ENTER from node=" + reply.node());

        pair<int,long long> key =
            { reply.operation().transaction().sender(), reply.timestamp() };

        clusters_[datapointToClusterMapping_[reply.operation().transaction().sender()]].leader_node_id = reply.node();
        shared_ptr<PendingRequest> pr;

        {
            lock_guard<mutex> lock(pendingMx_);
            auto it = pending_.find(key);
            if (it == pending_.end()) {
                logger_.log(logLevel::WARN, "[handleReply] No pending txn found for key");
                return;
            }
            pr = it->second;
        }

        {
            lock_guard<mutex> lk(pr->mtx);

            bool expected = false;
            if (!pr->completed.compare_exchange_strong(expected, true)) {
                // logger_.log(logLevel::DEBUG,
                //     "[handleReply] Duplicate reply ignored set=" + 
                //     to_string(reply.operation().transaction().sender()) + 
                //     " ts=" + to_string(reply.timestamp()));
                return;
            }
        
            pr->end_us = recvUs;

            long long latencyUs = pr->end_us - pr->start_us;
            {
                lock_guard<mutex> lk(metricsMx_);
                totalLatencyUs_ += latencyUs;
                maxLatencyUs_ = std::max(maxLatencyUs_, latencyUs);
                minLatencyUs_ = std::min(minLatencyUs_, latencyUs);
                completedTxns_++;
            }
            pr->next_retry_ts = 0;
            pr->reply = make_shared<Reply>(reply);

            globalEndUs_.store(recvUs);

            logger_.log(logLevel::INFO,
                "[handleReply] COMPLETE request= " + pr->request->DebugString() +
                " ts=" + to_string(key.second) +
                " processed=" + to_string(reply.successfully_processed()) +
                " balance=" + to_string(reply.balance_value()) +
                " err=" + reply.error_message(), true);
        }
        

        // logger_.log(logLevel::INFO, "[handleReply] EXIT");
    }

    bool handleTransaction(const int& set_number, shared_ptr<Operation> operation) {
        auto pr = make_shared<PendingRequest>();
        pr->timestamp = stoll(to_string(getCurrentTimestampMs()) + to_string(transactionId_.fetch_add(1)+1));

        Request r;
        r.set_timestamp(pr->timestamp);
        r.mutable_operation()->CopyFrom(*operation);
        pr->request = make_shared<Request>(r);

        string node_id;
        if (operation->type()==FAILURE || operation->type()==RECOVERY) {
            node_id = operation->node_id();
        } else {
            int sender = operation->transaction().sender();
            const string& cluster = datapointToClusterMapping_[sender];
            node_id = clusters_[cluster].leader_node_id;
            {
                lock_guard<mutex> lock(pendingMx_);
                pending_[{sender, pr->timestamp}] = pr;
                pr->next_retry_ts = getCurrentTimestampMs() + retryIntervalMs_;
            }
        }

        

        logger_.log(logLevel::INFO,
            "[handleTransaction] SEND set=" + to_string(set_number) +
            " Request= " + r.DebugString() +
            " node=" + node_id, true);

        sendAsync(r, node_id);
        return true;
    }


    long long getCurrentTimestampMs() {
        auto now = system_clock::now();
        auto ms = time_point_cast<milliseconds>(now);
        return ms.time_since_epoch().count();
    }
	
	inline long long nowUs() {
		return duration_cast<microseconds>(
				   high_resolution_clock::now().time_since_epoch()
			   ).count();
	}

};

int main(int argc, char* argv[]) {
    struct sigaction sa{};
    sa.sa_handler = crash_handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = SA_RESETHAND;
    sigaction(SIGSEGV, &sa, nullptr);
    sigaction(SIGABRT, &sa, nullptr);

    int port = -1;
    string id;

    for (int i = 1; i < argc; i++) {
        string arg = argv[i];
        if (arg == "--id" && i + 1 < argc) id = argv[++i];
        else if (arg == "--port" && i + 1 < argc) port = stoi(argv[++i]);
    }

    if (id.empty() || port == -1) {
        cerr << "Usage: ./client --id <id> --port <port>";
        return 1;
    }

    MainClient client(id, port, "client_"+id+".txt");
    client.run();
    return 0;
}
