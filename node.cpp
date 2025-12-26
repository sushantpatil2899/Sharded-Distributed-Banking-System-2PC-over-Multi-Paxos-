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
#include <unordered_set>
#include <set>
#include <mutex>
#include <atomic>
#include <algorithm>
#include "logger.h"
#include <random>
#include <openssl/sha.h>
#include <map>
#include <iomanip>
#include "threadpool.h"
#include "resettable_timer.h"
#include "db_access_helper.h"
#include "ballot.h"
#include <execinfo.h>
#include <signal.h>
#include <unistd.h>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <shared_mutex>

static void crash_handler(int sig) {
    void* arr[32];
    int n = backtrace(arr, 32);
    fprintf(stderr, "\n[CRASH] signal %d\n", sig);
    backtrace_symbols_fd(arr, n, STDERR_FILENO);
    _Exit(128 + sig);
}

using std::atomic;
using std::cerr;
using std::chrono::seconds;
using std::chrono::milliseconds;
using std::cout;
using std::endl;
using std::ifstream;
using std::lock_guard;
using std::map;
using std::exit;
using std::move;
using std::mutex;
using std::max_element;
using std::max;
using std::min;
using std::minmax_element;
using std::min_element;
using std::string;
using std::pair;
using std::tuple;
using std::hash;
using std::find;
using std::thread;
using std::to_string;
using std::unique_ptr;
using std::shared_ptr;
using std::hex;
using std::make_shared;
using std::deque;
using std::unordered_map;
using std::map;
using std::unordered_set;
using std::vector;
using json = nlohmann::json;
using logLevel = Logger::Level;
using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::CompletionQueue;
using grpc::Status;
using std::this_thread::sleep_for;
using std::stoi;
using std::set;
using std::shared_mutex;
using std::shared_lock;
using std::unique_lock;

class MainNode
{
public:
    MainNode(string id, int port, string clusterId, string dbFile, string logFile)
        : port_(port),
          logger_(logFile, {logLevel::DEBUG, logLevel::INFO, logLevel::WARN, logLevel::ERROR, logLevel::MSG_IN, logLevel::MSG_OUT}, Logger::Output::FILE),
          id_(move(id)),
          processId_(stoi(id_.substr(1))),
          clusterId_(move(clusterId)),
          dbFile_(move(dbFile)),
          dbAccess_(dbFile_, &logger_),
          gen(rd()),
          cqThread_(&MainNode::ProcessCompletions, this) {}

    void run()
    {
        //logger_.log(logLevel::INFO, "[Func: run] ENTER - Starting node setup.");
        runServer();
        //logger_.log(logLevel::DEBUG, "[Func: run] ACTION - Server started successfully.");

        ballotNumber_ = Ballot(0, processId_);
        highestPromisedBallotNumber_ = Ballot(0, processId_);
        nodeThread_.join();
        //logger_.log(logLevel::INFO, "[Func: run] EXIT - Node run completed.");
    }

    ~MainNode()
    {
        //logger_.log(logLevel::INFO, "[Func: ~MainNode] ENTER - Shutting down node and cleaning up resources.");
        for (auto &kv : nodes_) {
            Node &node = kv.second;
            {
                std::lock_guard<std::mutex> lk(node.acceptStreamQueueMx);
                node.acceptStreamRunning = false;
            }
            node.acceptStreamQueueCv.notify_all();
            if (node.acceptStreamThread.joinable())
                node.acceptStreamThread.join();

            {
                std::lock_guard<std::mutex> lk(node.commitStreamQueueMx);
                node.commitStreamRunning = false;
            }
            node.commitStreamQueueCv.notify_all();
            if (node.commitStreamThread.joinable())
                node.commitStreamThread.join();
            
            {
                std::lock_guard<std::mutex> lk(node.acceptedStreamQueueMx);
                node.acceptedStreamRunning = false;
            }
            node.acceptedStreamQueueCv.notify_all();
            if (node.acceptedStreamThread.joinable())
                node.acceptedStreamThread.join();
        }
        cq_.Shutdown();
        //logger_.log(logLevel::DEBUG, "[Func: ~MainNode] ACTION - Completion queue shutdown initiated.");
        if (cqThread_.joinable()) cqThread_.join();
        if (server_) 
        {
            server_->Shutdown();
            //logger_.log(logLevel::DEBUG, "[Func: ~MainNode] ACTION - Server shutdown completed.");
        }
        if (nodeThread_.joinable()) nodeThread_.join();
        //logger_.log(logLevel::INFO, "[Func: ~MainNode] EXIT - Cleanup completed successfully.");
    }

private:
    struct Node
    {
        string id;
        string host;
        int port;
        string cluster_id;
        unique_ptr<NodeService::Stub> nodeStub;
        vector<unique_ptr<NodeService::Stub>> nodeStubs;
        thread acceptStreamThread;
        mutex acceptStreamQueueMx;
        condition_variable acceptStreamQueueCv;
        deque<Accept> acceptStreamQueue;
        bool acceptStreamRunning = false;
        thread commitStreamThread;
        mutex commitStreamQueueMx;
        condition_variable commitStreamQueueCv;
        deque<Commit> commitStreamQueue;
        bool commitStreamRunning = false;
        thread acceptedStreamThread;
        mutex acceptedStreamQueueMx;
        condition_variable acceptedStreamQueueCv;
        deque<Accepted> acceptedStreamQueue;
        bool acceptedStreamRunning = false;
    };

    struct Cluster {
        string cluster_id;
        unordered_set<string> node_ids;
        int total_nodes = 0;
        int fault_nodes = 0;
        vector<int> datapoint_range;
        string leader_node_id;
    };

    struct Client
    {
        string id;
        string host;
        int port;
        unique_ptr<NodeService::Stub> nodeStub;
    };

    class OrchestratorServiceImpl final : public ::Orchestrator::Service
    {
    public:
        OrchestratorServiceImpl(Logger &logger, MainNode &orig) : logger_(logger), nodeOrig(orig) {}
        grpc::Status ToSetupNode(grpc::ServerContext *context,
                                            const NodeSetupRequest *request,
                                            Empty *response) override
        {
            //logger_.log(logLevel::INFO, "[Func: ToSetupNode] ENTER - Received NodeSetupRequest from orchestrator.");
            // //logger_.log(logLevel::MSG_IN, "[RPC: ToSetupNode] - "+request->DebugString());
            nodeOrig.consumeNodeSetupRequest(*request);
            //logger_.log(logLevel::INFO, "[Func: ToSetupNode] EXIT - Node setup request processed successfully.");
            return grpc::Status::OK;
        }

        grpc::Status SendShutdown(grpc::ServerContext *context,
                                            const Empty *request,
                                            Empty *response) override
        {
            //logger_.log(logLevel::INFO, "[Func: SendShutdown] ENTER - Received Node Shutdown from orchestrator.");
            thread([this]() {
                nodeOrig.stopServer();
                exit(0);
            }).detach();
            return grpc::Status::OK;
        }

        grpc::Status CallPrintBalance(grpc::ServerContext *context,
                                            const HelperFunctionRequest *request,
                                            PrintBalanceResponse *response) override
        {
            //logger_.log(logLevel::INFO, "[Func: CallPrintBalance] ENTER - Received CallPrintBalance request from orchestrator.");
            if (request->request_type()=="PrintBalance") {
                int value = nodeOrig.dbAccess_.read_datapoint(request->datapoint());
                response->set_node(nodeOrig.id_);
                response->set_request_type(request->request_type());
                response->set_datapoint(request->datapoint());
                response->set_value(value);
                return grpc::Status::OK;
            }
            return grpc::Status::CANCELLED;
            //logger_.log(logLevel::INFO, "[Func: CallPrintBalance] EXIT - CallPrintBalance request processed successfully.");
        }

        grpc::Status CallPrintDB(grpc::ServerContext *context,
                                            const HelperFunctionRequest *request,
                                            PrintDBResponse *response) override
        {
            //logger_.log(logLevel::INFO, "[Func: CallPrintDB] ENTER - Received CallPrintDB request from orchestrator.");
            if (request->request_type()=="PrintDB") {
                response->set_node(nodeOrig.id_);
                response->set_request_type(request->request_type());
                auto* data_update_map = response->mutable_data_updates();
                for (const auto& i : nodeOrig.touchedDatapoints_) {
                    int value = nodeOrig.dbAccess_.read_datapoint(i);
                    (*data_update_map)[i] = value;
                }
                return grpc::Status::OK;
            }
            return grpc::Status::CANCELLED;
            //logger_.log(logLevel::INFO, "[Func: CallPrintDB] EXIT - CallPrintDB request processed successfully.");
        }

        grpc::Status CallPrintView(grpc::ServerContext *context,
                                            const HelperFunctionRequest *request,
                                            Empty *response) override
        {
            //logger_.log(logLevel::INFO, "[Func: CallPrintView] ENTER - Received CallPrintView request from orchestrator.");
            if (request->request_type()=="PrintView") {
                cout << "Total number of NEW VIEW messages generated: " + to_string(nodeOrig.newViewMessageList_.size()) + "\n";
                for (const auto& nv: nodeOrig.newViewMessageList_) {
                    cout << nv <<"\n";
                }
            }
            return grpc::Status::OK;
            //logger_.log(logLevel::INFO, "[Func: CallPrintView] EXIT - CallPrintView request processed successfully.");
        }

    private:
        Logger &logger_;
        MainNode &nodeOrig;
    };

    class NodeServiceImpl final : public ::NodeService::Service
    {
    public:
        NodeServiceImpl(Logger &logger, MainNode &orig) : logger_(logger), nodeOrig(orig) {}

        void SendRequestAbs(const Request *request) 
        {
            //logger_.log(logLevel::INFO, "[Func: SendRequest] ENTER - Incoming request.");
            logger_.log(logLevel::MSG_IN, "[RPC: SendRequest] - " + request->DebugString());

            if (request->operation().type() == FAILURE) {
                //logger_.log(logLevel::WARN, "[Func: SendRequest] BRANCH: FAILURE command received -> marking node as down.");
                nodeOrig.iAmLeader_.store(false);
                nodeOrig.nodeStatus_.store(false);
                // nodeOrig.stopTnTimer();
                if (nodeOrig.tnTimer_.is_running()) nodeOrig.tnTimer_.stop();
                if (nodeOrig.tpTimer_.is_running()) nodeOrig.tpTimer_.stop();
                //logger_.log(logLevel::INFO, "[Func: SendRequest] EXIT - FAILURE processed.");
                return;
            }

            if (request->operation().type() == RECOVERY) {
                //logger_.log(logLevel::WARN, "[Func: SendRequest] BRANCH: RECOVERY command received -> marking node as up.");
                nodeOrig.getRecovered();
                //logger_.log(logLevel::INFO, "[Func: SendRequest] EXIT - RECOVERY processed.");
                return;
            }

            if (!nodeOrig.nodeStatus_.load()) {
                //logger_.log(logLevel::WARN, "[Func: SendRequest] BRANCH: nodeStatus_ = false (node inactive).");
                //logger_.log(logLevel::INFO, "[Func: SendRequest] EXIT - Returning CANCELLED due to inactive node.");
                return;
            }

            //logger_.log(logLevel::DEBUG, "[Func: SendRequest] BRANCH: nodeStatus_ = true");

            string request_digest = nodeOrig.serializeDeterministic(*request);
            {
                lock_guard<mutex> lg(nodeOrig.clientTransactionsExecutionLogMx_);
                auto it = nodeOrig.clientTransactionsExecutionLog_.find(request_digest);
                if (it != nodeOrig.clientTransactionsExecutionLog_.end()) {
                    //logger_.log(logLevel::DEBUG, "[Func: SendRequest] BRANCH: Request already executed -> resending reply.");
                    nodeOrig.sendReplyToClient(*it->second);
                    //logger_.log(logLevel::INFO, "[Func: SendRequest] EXIT - Duplicate request handled.");
                    return;
                }
            }

            {
                lock_guard<mutex> lg(nodeOrig.acceptedRequestsMx_);
                auto it = nodeOrig.acceptedRequests_.find(request_digest);
                if (it != nodeOrig.acceptedRequests_.end()) {
                    //logger_.log(logLevel::INFO, "[SendRequest] Request already accepted. ");
                    return;
                }
            }
            

            if (nodeOrig.iAmLeader_.load()) {

                //logger_.log(logLevel::DEBUG, "[Func: SendRequest] BRANCH: I am leader -> enqueuing request. Calling startTnTimer().");
                nodeOrig.startTnTimer();
                nodeOrig.threadPool_.enqueue([this, requestCopy = *request]() {
                    this->nodeOrig.handleRequest(requestCopy);
                });
                // nodeOrig.handleRequest(*request);
                //logger_.log(logLevel::INFO, "[Func: SendRequest] EXIT - Request handled by leader.");
                return;
            }

            if (nodeOrig.isLeaderKnown_.load()) {
                //logger_.log(logLevel::DEBUG, "[Func: SendRequest] BRANCH: Leader known -> forwarding request.");
                if (request->operation().type() != READ_ONLY) {
                    //logger_.log(logLevel::DEBUG, "[Func: SendRequest] Since request is not read only, calling startTnTimer().");
                    nodeOrig.startTnTimer();
                } 

                //logger_.log(logLevel::DEBUG, "[Func: SendRequest] ACTION - Request forwarded to leader.");
                //logger_.log(logLevel::INFO, "[Func: SendRequest] EXIT - Request forwarded.");
                return;
            }

            {
                //logger_.log(logLevel::DEBUG, "[Func: SendRequest] BRANCH: No leader known -> queueing request & triggering leader election.");
                lock_guard<mutex> lk(nodeOrig.pendingRequestsMx_);
                nodeOrig.pendingRequests_.push_back(make_shared<Request>(*request));
            }
            bool expected = false;
            if (nodeOrig.isLeaderElectionInProgress_.compare_exchange_strong(expected, true)) {
                //logger_.log(logLevel::DEBUG, "[Func: SendRequest] ACTION - Starting leader election.");
                nodeOrig.threadPool_.enqueue([this]() {
                    this->nodeOrig.leaderElection();
                });
            }

            //logger_.log(logLevel::INFO, "[Func: SendRequest] EXIT - Request queued & leader election triggered.");
            return;
        }

        grpc::Status SendRequestStream(grpc::ServerContext* context,
                                            grpc::ServerReader<Request>* reader,
                                            Empty* response) override
        {
            logger_.log(logLevel::INFO, "[Func: SendRequestStream] ENTER - Starting stream.");
            Request request;
            while (reader->Read(&request)) {
                nodeOrig.threadPool_.enqueue([this, requestCopy = request]() {
                    this->SendRequestAbs(&requestCopy);
                });
            }
            //logger_.log(logLevel::INFO, "[Func: SendRequest] EXIT - Request queued & leader election triggered.");
            return grpc::Status::OK;
        }

        grpc::Status SendPrepare(grpc::ServerContext *context,
                                            const Prepare *prepare,
                                            Empty *response) override
        {
            logger_.log(logLevel::MSG_IN, "[RPC: SendPrepare] - " + prepare->DebugString());
            if (!nodeOrig.nodeStatus_.load()) 
            {
                //logger_.log(logLevel::WARN, "[Func: SendPrepare] BRANCH: nodeStatus_ -> false (server inactive)");
                //logger_.log(logLevel::INFO, "[Func: SendPrepare] EXIT - Returning CANCELLED due to inactive node.");
                return grpc::Status::CANCELLED;
            }

            Ballot ballot_no(prepare->ballot_number().term_number(), prepare->ballot_number().process_id());
            {
                shared_lock lk(nodeOrig.highestPromisedBallotNumberMx_);
                if (ballot_no < nodeOrig.highestPromisedBallotNumber_) {
                    //logger_.log(logLevel::INFO, "[Func: SendPrepare] EXIT - Returning CANCELLED due to smaller ballot number.");
                    return grpc::Status::CANCELLED;
                }
            }

            //logger_.log(logLevel::MSG_IN, "[Func: SendPrepare] - Calling isTnTimerRunning().");
            if (nodeOrig.isTnTimerRunning()) {
                lock_guard<mutex>lk (nodeOrig.validPrepareMx_);
                nodeOrig.validPrepare_.push_back(make_shared<Prepare>(*prepare));
            }
            else {
                bool update_term_no = false;
                {
                    shared_lock lk(nodeOrig.ballotNumberMx_);
                    update_term_no = (nodeOrig.ballotNumber_.term_no() != ballot_no.term_no());
                    
                }
                if (update_term_no) {
                    unique_lock lk(nodeOrig.ballotNumberMx_);
                    nodeOrig.ballotNumber_.set_term(ballot_no.term_no());
                }
                {
                    unique_lock lk(nodeOrig.highestPromisedBallotNumberMx_);
                    nodeOrig.highestPromisedBallotNumber_ = ballot_no;
                }

                Promise promise = nodeOrig.createPromiseMessage(ballot_no);
                auto* call = new MainNode::AsyncNodeCall;
                call->response_reader = nodeOrig.nodes_[prepare->node()].nodeStub->AsyncSendPromise(&call->context, promise, &nodeOrig.cq_);
                call->response_reader->Finish(&call->reply, &call->status, (void*)call);
                if (!nodeOrig.tpTimer_.is_running()) {
                    //logger_.log(logLevel::DEBUG, "[Func: SendPrepare] BRANCH: tpTimer_ not running -> starting timeout tpTimer_.");
                    nodeOrig.tpTimer_.start(milliseconds(nodeOrig.tpTimeoutMs_.load()), [this]() {
                    });
                }
                else {
                    //logger_.log(logLevel::DEBUG, "[Func: SendPrepare] BRANCH: tpTimer_ running -> resetting timeout tpTimer_.");
                    nodeOrig.tpTimer_.reset(milliseconds(nodeOrig.tpTimeoutMs_.load()));
                }
            }
            //logger_.log(logLevel::INFO, "[Func: SendPrepare] EXIT - Returning OK.");
            return grpc::Status::OK;
        }

        grpc::Status SendPrepare2PC(grpc::ServerContext *context,
                                            const Prepare_2PC *prepare_2pc,
                                            Empty *response) override
        {
            //logger_.log(logLevel::MSG_IN, "[RPC: SendPrepare2PC] - " + prepare_2pc->DebugString());
            if (!nodeOrig.nodeStatus_.load()) 
            {
                //logger_.log(logLevel::WARN, "[Func: SendPrepare2PC] BRANCH: nodeStatus_ -> false (server inactive)");
                //logger_.log(logLevel::INFO, "[Func: SendPrepare2PC] EXIT - Returning CANCELLED due to inactive node.");
                return grpc::Status::CANCELLED;
            }

            nodeOrig.clusters_[nodeOrig.nodes_[prepare_2pc->node()].cluster_id].leader_node_id = prepare_2pc->node();

            if (nodeOrig.iAmLeader_.load()) {
                string request_digest = nodeOrig.serializeDeterministic(prepare_2pc->request());
                int seqNum = -1;
                {
                    lock_guard<mutex> lg(nodeOrig.crossShardRequestToSeqNumMx_);
                    auto it = nodeOrig.crossShardRequestToSeqNum_.find(request_digest);
                    if (it != nodeOrig.crossShardRequestToSeqNum_.end()) {
                        //logger_.log(logLevel::DEBUG, "[Func: SendPrepare2PC] BRANCH: Request already received, checking the status.");
                        seqNum = it->second;
                    }
                }
                if (seqNum != -1) {
                    //logger_.log(logLevel::MSG_IN, "[RPC: SendPrepare2PC] - seqNUm - "+ to_string(seqNum) + "| Trying to acquire lock for sequenceLogMx_.");
                    shared_ptr<MainNode::LogData> ld = nullptr;
                    {
                        lock_guard<mutex> lk(nodeOrig.sequenceLogMx_);
                        //logger_.log(logLevel::MSG_IN, "[RPC: SendPrepare2PC] - seqNUm - "+ to_string(seqNum) + "| Acquired lock for sequenceLogMx_.");
                        ld = nodeOrig.sequenceLog_[seqNum];
                    }
                    //logger_.log(logLevel::MSG_IN, "[RPC: SendPrepare2PC] - seqNUm - "+ to_string(seqNum) + "| Released lock for sequenceLogMx_.");

                    Prepared_2PC prepared_2pc;
                    bool send_prepared_2pc = false;

                    Abort_2PC abort_2pc;
                    bool send_abort_2pc = false;
                    {
                        lock_guard<mutex> lk(ld->mtx);
                        if ((ld->cross_shard_consensus.stage == "PREPARE" || ld->cross_shard_consensus.stage == "COMMIT") &&
                            ld->cross_shard_consensus.prepare_consensus.prepared_2pc != nullptr) {
                                //logger_.log(logLevel::MSG_IN, "[RPC: SendPrepare2PC] - seqNUm - "+ to_string(seqNum) + "| Branch: PREPARE or COMMIT stage with prepared_2pc.");
                                prepared_2pc = *ld->cross_shard_consensus.prepare_consensus.prepared_2pc;
                                send_prepared_2pc = true;
                        }
                        else if (ld->cross_shard_consensus.stage == "ABORT" ) {
                            //logger_.log(logLevel::MSG_IN, "[RPC: SendPrepare2PC] - seqNUm - "+ to_string(seqNum) + "| Branch: ABORT stage.");

                            if (ld->cross_shard_consensus.abort_consensus.abort_2pc != nullptr) {
                                //logger_.log(logLevel::MSG_IN, "[RPC: SendPrepare2PC] - seqNUm - "+ to_string(seqNum) + "| Branch: abort_2pc exist.");
                                abort_2pc = *ld->cross_shard_consensus.abort_consensus.abort_2pc;
                                send_abort_2pc = true;
                            }
                            else {
                                //logger_.log(logLevel::MSG_IN, "[RPC: SendPrepare2PC] - seqNUm - "+ to_string(seqNum) + "| Branch: abort_2pc doesn't exist.");
                            }                            
                        }
                    }
                    if (send_prepared_2pc) {
                        auto* call = new MainNode::AsyncNodeCall;
                        call->response_reader = nodeOrig.nodes_[prepare_2pc->node()].nodeStub->AsyncSendPrepared2PC(&call->context, prepared_2pc, &nodeOrig.cq_);
                        call->response_reader->Finish(&call->reply, &call->status, (void*)call);
                    }

                    if (send_abort_2pc) {
                        auto* call = new MainNode::AsyncNodeCall;
                        call->response_reader = nodeOrig.nodes_[prepare_2pc->node()].nodeStub->AsyncSendAbort2PC(&call->context, abort_2pc, &nodeOrig.cq_);
                        call->response_reader->Finish(&call->reply, &call->status, (void*)call);
                    }
                }
                else {
                    nodeOrig.threadPool_.enqueue([this, requestCopy = prepare_2pc->request()]() {
                        this->nodeOrig.handleRequest(requestCopy);
                    });
                    //logger_.log(logLevel::MSG_IN, "[RPC: SendPrepare2PC] - calling startTnTimer()");
                    nodeOrig.startTnTimer();
                }
                return grpc::Status::OK;
            }

            if (nodeOrig.isLeaderKnown_.load()) {
                {
                    shared_lock lk(nodeOrig.leaderIdMx_);
                    auto* call = new MainNode::AsyncNodeCall;
                    call->response_reader = nodeOrig.nodes_[nodeOrig.leaderId_].nodeStub->AsyncSendPrepare2PC(&call->context, *prepare_2pc, &nodeOrig.cq_);
                    call->response_reader->Finish(&call->reply, &call->status, (void*)call);
                }
                //logger_.log(logLevel::MSG_IN, "[RPC: SendPrepare2PC] - calling startTnTimer()");
                nodeOrig.startTnTimer();
                return grpc::Status::OK;
            }

            {
                lock_guard<mutex> lk(nodeOrig.pendingRequestsMx_);
                nodeOrig.pendingRequests_.push_back(make_shared<Request>(prepare_2pc->request()));
            }

            bool expected = false;
            if (nodeOrig.isLeaderElectionInProgress_.compare_exchange_strong(expected, true)) {
                //logger_.log(logLevel::DEBUG, "[Func: SendPrepare2PC] ACTION - Starting leader election.");
                nodeOrig.threadPool_.enqueue([this]() {
                    this->nodeOrig.leaderElection();
                });
            }
            
            return grpc::Status::OK;
        }

        void SendAcceptAbs(const Accept *accept) 
        {
            logger_.log(logLevel::DEBUG, "[Func: SendAccept] ENTER - " + accept->DebugString());

            if (!nodeOrig.nodeStatus_.load()) 
            {
                //logger_.log(logLevel::WARN, "[Func: SendAccept] BRANCH: nodeStatus_ = false (server inactive)");
                //logger_.log(logLevel::INFO, "[Func: SendAccept] EXIT - Returning CANCELLED due to inactive node.");
                return;
            }

            //logger_.log(logLevel::DEBUG, "[Func: SendAccept] STATE - Received ballot_number(term=" + to_string(accept->ballot_number().term_number()) + ", pid=" + to_string(accept->ballot_number().process_id()) + ")");

            Ballot ballot_number(accept->ballot_number().term_number(), accept->ballot_number().process_id());
            bool update_promised_ballot_no = false;
            {
                shared_lock lk(nodeOrig.highestPromisedBallotNumberMx_);
                //logger_.log(logLevel::DEBUG, "[Func: SendAccept] STATE - Current highestPromisedBallotNumber_ = " + nodeOrig.highestPromisedBallotNumber_.to_string());
                if (ballot_number < nodeOrig.highestPromisedBallotNumber_) {
                    //logger_.log(logLevel::INFO, "[Func: SendAccept] EXIT - Returning CANCELLED due to smaller ballot number.");
                    return;
                }
                update_promised_ballot_no = (ballot_number > nodeOrig.highestPromisedBallotNumber_);
            }

            if (update_promised_ballot_no) {
                unique_lock lk(nodeOrig.highestPromisedBallotNumberMx_);
                nodeOrig.highestPromisedBallotNumber_ = ballot_number;
                //logger_.log(logLevel::DEBUG, "[Func: SendAccept] STATE - Updated highestPromisedBallotNumber_ to " + nodeOrig.highestPromisedBallotNumber_.to_string());
            }

            bool update_term_no = false;
            {
                shared_lock lk(nodeOrig.ballotNumberMx_);
                update_term_no = (nodeOrig.ballotNumber_.term_no() != ballot_number.term_no());
            }
            if (update_term_no) {
                unique_lock lk(nodeOrig.ballotNumberMx_);
                //logger_.log(logLevel::DEBUG, "[Func: SendAccept] STATE - Updated local ballotNumber_ term to " + to_string(ballot_number.term_no()));
                nodeOrig.ballotNumber_.set_term(ballot_number.term_no());
            }

            if (nodeOrig.iAmLeader_.load()) {
                //logger_.log(logLevel::INFO, "[Func: SendAccept] BRANCH: iAmLeader_ = true -> resetting leader state. Calling stopTnTimer()");
                nodeOrig.iAmLeader_.store(false);
                nodeOrig.stopTnTimer();
            }

            if (!nodeOrig.isLeaderKnown_.load()) {
                //logger_.log(logLevel::DEBUG, "[Func: SendAccept] STATE - isLeaderKnown_ was false -> setting to true.");
                nodeOrig.isLeaderKnown_.store(true);
            }
            
            bool update_leader_id = false;
            {
                shared_lock lk(nodeOrig.leaderIdMx_);
                update_leader_id = (nodeOrig.leaderId_ != accept->node());
            }
            if (update_leader_id) {
                unique_lock lk(nodeOrig.leaderIdMx_);
                //logger_.log(logLevel::INFO, "[Func: SendAccept] STATE - Updating leaderId_ from " + nodeOrig.leaderId_ + " to " + accept->node());
                nodeOrig.leaderId_ = accept->node();
            }

            string request_digest = nodeOrig.serializeDeterministic(accept->request());
            //logger_.log(logLevel::DEBUG, "[Func: SendAccept] STATE - Computed request_digest = " + request_digest);


            int seqNum = accept->sequence_number();
            //logger_.log(logLevel::DEBUG, "[Func: SendAccept] STATE - sequence_number = " + to_string(seqNum));
            shared_ptr<MainNode::LogData> ld = nullptr;
            //logger_.log(logLevel::MSG_IN, "[RPC: SendAccept] - seqNUm - "+ to_string(seqNum) + "| Trying to acquire lock for sequenceLogMx_.");
            {
                lock_guard<mutex> lk(nodeOrig.sequenceLogMx_);
                //logger_.log(logLevel::MSG_IN, "[RPC: SendAccept] - seqNUm - "+ to_string(seqNum) + "| Acquired lock for sequenceLogMx_.");
                auto it = nodeOrig.sequenceLog_.find(seqNum);
                if (it!=nodeOrig.sequenceLog_.end()) {
                    ld = it->second;
                    //logger_.log(logLevel::DEBUG, "[Func: SendAccept] STATE - Found existing LogData for sequence_number " + to_string(seqNum));
                }
                else {
                    ld = make_shared<MainNode::LogData>();
                    ld->sequence_number = seqNum;
                    nodeOrig.sequenceLog_[seqNum] = ld;
                    //logger_.log(logLevel::DEBUG, "[Func: SendAccept] STATE - Created new LogData for sequence_number " + to_string(seqNum));
                }
            }
            //logger_.log(logLevel::MSG_IN, "[RPC: SendAccept] - seqNUm - "+ to_string(seqNum) + "| Released lock for sequenceLogMx_.");

            Accepted accepted;
            accepted.set_node(nodeOrig.id_);
            accepted.mutable_ballot_number()->CopyFrom(accept->ballot_number());
            accepted.set_sequence_number(seqNum);
            accepted.set_phase(accept->phase());
            accepted.set_is_no_op(accept->is_no_op());
            accepted.mutable_request()->CopyFrom(accept->request());
            bool is_intra_shard = false;
            bool is_sender_side = false;
            bool acquire_lock = false;
            bool is_accepted = false;
            {
                lock_guard<mutex> lk(ld->mtx);
                ld->ballot_number = ballot_number;
                if (accept->is_no_op() && !ld->is_no_op) {
                    //logger_.log(logLevel::DEBUG, "[Func: SendAccept] BRANCH: is_no_op = true");
                    ld->is_no_op = true;
                    ld->request = nullptr;
                    ld->request_digest.clear();
                }
                else if (!accept->is_no_op() && ld->request_digest != request_digest){
                    ld->is_no_op = false;
                    ld->request = make_shared<Request>(accept->request());
                    ld->request_digest = request_digest;
                    //logger_.log(logLevel::DEBUG, "[Func: SendAccept] STATE - is_no_op = false and digest doesn't match.");
                }
                
                if (accept->phase() == INTRA_SHARD) {
                    //logger_.log(logLevel::DEBUG, "[Func: SendAccept] BRANCH: phase = INTRA_SHARD");
                    ld->is_intra_shard = true;
                    ld->sender_side = false;
                    ld->intra_shard_consensus.accept_log.accept = make_shared<Accept>(*accept);
                    if (!ld->is_no_op && !ld->locks_released) {
                        //logger_.log(logLevel::DEBUG, "[Func: SendAccept] BRANCH : is_intra_shard=true.");
                        int sender = accept->request().operation().transaction().sender();
                        int receiver = accept->request().operation().transaction().receiver();
                        while (!nodeOrig.dbAccess_.lock_datapoint(sender, receiver, request_digest)) {
                            sleep_for(milliseconds(20));
                        }
                        nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "START");
                        // nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", sender);
                        // nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", receiver);
                    }
                    is_accepted = true;
                    is_intra_shard = true;
                }
                else {
                    //logger_.log(logLevel::DEBUG, "[Func: SendAccept] BRANCH: phase = CROSS_SHARD");
                    ld->is_intra_shard = false;
                    ld->sender_side = (nodeOrig.datapointToClusterMapping_[accept->request().operation().transaction().sender()]==nodeOrig.clusterId_);
                    //logger_.log(logLevel::DEBUG, "[Func: SendAccept] STATE - CROSS_SHARD: is_sender_side=" + string(ld->sender_side? "true":"false"));
                    is_sender_side = ld->sender_side;
                    if (!ld->locks_released && accept->phase()!=ABORT_CROSS_SHARD) {
                        //logger_.log(logLevel::DEBUG, "[Func: SendAccept] BRANCH : is_intra_shard=false.");
                        if (ld->sender_side) {
                            //logger_.log(logLevel::DEBUG, "[Func: SendAccept] BRANCH : is_sender_side=true.");
                            int sender = accept->request().operation().transaction().sender();
                            while (!nodeOrig.dbAccess_.lock_datapoint(sender, -1, ld->request_digest)) {
                                //logger_.log(logLevel::INFO, "[Func: SendAccept] LOOP - Waiting for locks to get free. sender=" + to_string(sender));
                                sleep_for(milliseconds(20));
                            }
                            nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "START");
                            // nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", sender);
                        }
                        else {
                            //logger_.log(logLevel::DEBUG, "[Func: SendAccept] BRANCH : is_sender_side=false.");
                            int receiver = accept->request().operation().transaction().receiver();
                            while (!nodeOrig.dbAccess_.lock_datapoint(receiver, -1, ld->request_digest)) {
                                //logger_.log(logLevel::INFO, "[Func: SendAccept] LOOP - Waiting for locks to get free. receiver=" + to_string(receiver));
                                sleep_for(milliseconds(20));
                            }
                            nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "START");
                            nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", receiver);
                        }
                    }
                                       
                    if (accept->phase() == PREPARE_CROSS_SHARD) {
                        if (ld->cross_shard_consensus.stage == "ABORT") {
                            //logger_.log(logLevel::DEBUG, "[Func: SendAccept] - seqNUm - "+ to_string(seqNum) + " | Returning CANCELLED, as state is ABORT");
                            return;
                        }
                        else if (ld->cross_shard_consensus.stage=="COMMIT") {
                            ld->cross_shard_consensus.prepare_consensus.accept_log.accept = make_shared<Accept>(*accept);
                            //logger_.log(logLevel::DEBUG, "[Func: SendAccept] - seqNUm - "+ to_string(seqNum) + " | Returning early, as state is COMMIT and not sending accepted.");
                            return;
                        }
                        ld->cross_shard_consensus.stage = "PREPARE";
                        ld->cross_shard_consensus.prepare_consensus.accept_log.accept = make_shared<Accept>(*accept);
                        //logger_.log(logLevel::DEBUG, "[Func: SendAccept] STATE - CROSS_SHARD stage set to PREPARE for sequence_number " + to_string(seqNum));
                    }
                    else if (accept->phase() == COMMIT_CROSS_SHARD) {
                        if (ld->cross_shard_consensus.stage == "ABORT") {
                            //logger_.log(logLevel::DEBUG, "[Func: SendAccept] - seqNUm - "+ to_string(seqNum) + " | Returning CANCELLED, as state is ABORT");
                            return;
                        }
                        else if (ld->cross_shard_consensus.stage=="COMMIT" && ld->cross_shard_consensus.commit_consensus.is_committed) {
                            ld->cross_shard_consensus.commit_consensus.accept_log.accept = make_shared<Accept>(*accept);
                            ld->cross_shard_consensus.prepare_consensus.is_committed = true;
                            ld->is_ready_to_execute = true;
                            //logger_.log(logLevel::DEBUG, "[Func: SendAccept] - seqNUm - "+ to_string(seqNum) + " | Returning early, as state is already COMMIT and is_committed=true; hence not sending accepted.");
                            return;
                        }
                        ld->cross_shard_consensus.stage = "COMMIT";
                        ld->cross_shard_consensus.commit_consensus.accept_log.accept = make_shared<Accept>(*accept);
                        ld->cross_shard_consensus.prepare_consensus.is_committed = true;
                        ld->is_ready_to_execute = true;
                        //logger_.log(logLevel::DEBUG, "[Func: SendAccept] STATE - CROSS_SHARD stage set to COMMIT for sequence_number " + to_string(seqNum));
                    }
                    else if (accept->phase() == ABORT_CROSS_SHARD) {
                        ld->cross_shard_consensus.stage = "ABORT";
                        ld->cross_shard_consensus.abort_consensus.accept_log.accept = make_shared<Accept>(*accept);
                        //logger_.log(logLevel::DEBUG, "[Func: SendAccept] STATE - CROSS_SHARD stage set to ABORT for sequence_number " + to_string(seqNum));
                    }
                    else {
                        //logger_.log(logLevel::INFO, "[Func: SendAccept] EXIT - Returning CANCELLED due to UNKNOWN accept phase in CROSS_SHARD.");
                        {
                            lock_guard<mutex> lk(nodeOrig.sequenceLogMx_);
                            nodeOrig.sequenceLog_.erase(seqNum);
                        }
                        return;
                    }
                    
                    {
                        lock_guard<mutex> lk(nodeOrig.crossShardRequestToSeqNumMx_);
                        nodeOrig.crossShardRequestToSeqNum_[ld->request_digest] = seqNum;
                        //logger_.log(logLevel::DEBUG, "[Func: SendAccept] STATE - crossShardRequestToSeqNum_ mapped request_digest to sequence_number " + to_string(seqNum));
                    }
                    is_accepted = true;
                } 
            }

            if (is_accepted) {
                //logger_.log(logLevel::DEBUG, "[Func: SendAccept] STATE - is_accepted = true.");
                {
                    lock_guard<mutex> lk(nodeOrig.acceptedRequestsMx_);
                    nodeOrig.acceptedRequests_.insert(request_digest);
                }
                {
                    lock_guard<mutex> lk(nodeOrig.awaitingLockReleaseHeapMx_);
                    nodeOrig.awaitingLockReleaseHeap_.insert(seqNum);
                }
                //logger_.log(logLevel::DEBUG, "[Func: SendAccept] STATE - Inserted request_digest into acceptedRequests_.");
                {
                    shared_lock lk(nodeOrig.leaderIdMx_);
                    auto* call = new MainNode::AsyncNodeCall;
                    logger_.log(logLevel::DEBUG, "[Func: SendAccept] RPC - Sending Accepted to leaderId_=" + nodeOrig.leaderId_ + " for sequence_number " + to_string(seqNum));
                    nodeOrig.sendAccepted(accepted, nodeOrig.leaderId_);
                }
            }
            else {
                //logger_.log(logLevel::MSG_IN, "[RPC: SendAccept] - seqNUm - "+ to_string(seqNum) + "| Trying to acquire lock for sequenceLogMx_.");
                {
                    lock_guard<mutex> lk(nodeOrig.sequenceLogMx_);
                    //logger_.log(logLevel::MSG_IN, "[RPC: SendAccept] - seqNUm - "+ to_string(seqNum) + "| Acquired lock for sequenceLogMx_.");
                    nodeOrig.sequenceLog_.erase(seqNum);
                    //logger_.log(logLevel::DEBUG, "[Func: SendAccept] STATE - Erased sequenceLog_ entry for sequence_number " + to_string(seqNum) + " because is_accepted = false.");
                }
                //logger_.log(logLevel::MSG_IN, "[RPC: SendAccept] - seqNUm - "+ to_string(seqNum) + "| Released lock for sequenceLogMx_.");
                //logger_.log(logLevel::INFO, "[Func: SendAccept] EXIT - Returning CANCELLED due to is_accepted being false.");
                return;
            }

            int old_val = nodeOrig.sequenceNumber_.load();
            while (true) {
                int desired = max(old_val, seqNum);
                if (nodeOrig.sequenceNumber_.compare_exchange_weak(old_val, desired)) {
                    //logger_.log(logLevel::DEBUG, "[Func: SendAccept] STATE - sequenceNumber_ updated to " + to_string(desired));
                    break;
                }
            }
            
            if (seqNum > nodeOrig.lastExecutedSeqNum_.load()) {
                //logger_.log(logLevel::MSG_IN, "[RPC: SendAccept] - seqNUm - "+ to_string(seqNum) + "| calling startTnTimer().");
                nodeOrig.startTnTimer();
            }
            //logger_.log(logLevel::DEBUG, "[Func: SendAccept] EXIT - Returning OK.");
            return;
        }

        grpc::Status SendAcceptStream(grpc::ServerContext* context,
                                            grpc::ServerReader<Accept>* reader,
                                            Empty* response) override
        {
            // logger_.log(logLevel::DEBUG, "[Func: SendAccept] ENTER - " + accept->DebugString());
            Accept accept;
            while (reader->Read(&accept)) {
                nodeOrig.threadPool_.enqueue([this, acceptCopy = accept]() {
                    this->SendAcceptAbs(&acceptCopy);
                });
            }
            
            //logger_.log(logLevel::DEBUG, "[Func: SendAccept] EXIT - Returning OK.");
            return grpc::Status::OK;
        }

        void SendAcceptedAbs(const Accepted *accepted) 
        {
            logger_.log(logLevel::MSG_IN, "[RPC: SendAccepted] - " + accepted->DebugString());
            if (!nodeOrig.nodeStatus_.load()) 
            {
                //logger_.log(logLevel::WARN, "[Func: SendAccepted] BRANCH: nodeStatus_ -> false (server inactive)");
                //logger_.log(logLevel::INFO, "[Func: SendAccepted] EXIT - Returning CANCELLED due to inactive node.");
                return;
            }

            if (!nodeOrig.iAmLeader_.load()) {
                //logger_.log(logLevel::INFO, "[Func: SendAccepted] EXIT - Returning CANCELLED since node isn't the leader so accepted is old.");
                return;
            }

            Ballot ballot_number(accepted->ballot_number().term_number(), accepted->ballot_number().process_id());
            {
                shared_lock lk(nodeOrig.highestPromisedBallotNumberMx_);
                if (ballot_number != nodeOrig.highestPromisedBallotNumber_) {
                    //logger_.log(logLevel::INFO, "[Func: SendAccepted] EXIT - Returning CANCELLED due to mismatch in ballot number.");
                    return;
                }
            }

            int seqNum = accepted->sequence_number();
            string node = accepted->node();
            shared_ptr<MainNode::LogData> ld;
            //logger_.log(logLevel::MSG_IN, "[RPC: SendAccepted] - seqNUm - "+ to_string(seqNum) + "| Trying to acquire lock for sequenceLogMx_.");
            {
                lock_guard<mutex> lk(nodeOrig.sequenceLogMx_);
                //logger_.log(logLevel::MSG_IN, "[RPC: SendAccepted] - seqNUm - "+ to_string(seqNum) + "| Acquired lock for sequenceLogMx_.");
                auto it = nodeOrig.sequenceLog_.find(seqNum);
                if (it != nodeOrig.sequenceLog_.end()) {
                    ld = it->second;
                }
                else {
                    //logger_.log(logLevel::WARN, "[Func: SendAccepted] BRANCH: No SequenceLog_ entry found for seq=" + to_string(seqNum));
                    //logger_.log(logLevel::INFO, "[Func: SendAccepted] EXIT - Returning CANCELLED due to missing entry.");
                    //logger_.log(logLevel::MSG_IN, "[RPC: SendAccepted] - seqNUm - "+ to_string(seqNum) + "| Released lock for sequenceLogMx_.");
                    return;
                }
            }
            //logger_.log(logLevel::MSG_IN, "[RPC: SendAccepted] - seqNUm - "+ to_string(seqNum) + "| Released lock for sequenceLogMx_.");
            Commit commit;
            commit.mutable_ballot_number()->CopyFrom(accepted->ballot_number());
            commit.set_sequence_number(seqNum);
            commit.set_phase(accepted->phase());
            commit.mutable_request()->CopyFrom(accepted->request());
            commit.set_is_no_op(accepted->is_no_op());
            commit.set_node(nodeOrig.id_);
            bool call_execute = false;
            bool send_commit = false;

            Accept accept;
            bool send_accept = false;

            Commit_2PC commit_2pc;
            bool send_commit_2pc = false;

            Prepared_2PC prepared_2pc;
            bool send_prepared_2pc = false;

            Reply reply;
            bool send_reply = false;

            Ack_2PC ack_2pc;
            bool send_ack_2pc = false;

            bool release_locks_and_delete_logs = false;
            bool sender_side = false;
            string request_digest;

            bool perform_undo = false;

            Abort_2PC abort_2pc;
            bool send_abort_2pc = false;
            

            {
                lock_guard<mutex> lk(ld->mtx);
                if (accepted->phase()==INTRA_SHARD) {
                    auto it = ld->intra_shard_consensus.accept_log.nodes_received_from.find(node);
                    if (it != ld->intra_shard_consensus.accept_log.nodes_received_from.end()) {
                        //logger_.log(logLevel::INFO, "[Func: SendAccepted] EXIT - Returning CANCELLED since accepted from node " + node + " is already processed.");
                        return;
                    }

                    ld->intra_shard_consensus.accept_log.nodes_received_from.insert(node);
                    ld->intra_shard_consensus.accept_log.accepted_received.push_back(make_shared<Accepted>(*accepted));
                    ld->intra_shard_consensus.accept_log.count_of_accepted_received++;

                    if (ld->intra_shard_consensus.accept_log.count_of_accepted_received>=nodeOrig.noOfFaultyNodes_ 
                        && !ld->intra_shard_consensus.accept_log.has_consensus) {
                        ld->intra_shard_consensus.accept_log.has_consensus = true;
                        ld->intra_shard_consensus.commit_log.commit = make_shared<Commit>(commit);
                        ld->intra_shard_consensus.is_committed = true;
                        ld->is_ready_to_execute = true;
                        ld->is_ready_to_release_locks = true;
                        call_execute = true;
                        send_commit = true;
                    }
                }
                else if (accepted->phase()==PREPARE_CROSS_SHARD) {
                    if (ld->cross_shard_consensus.stage != "PREPARE") {
                        //logger_.log(logLevel::INFO, "[Func: SendAccepted] EXIT - Returning CANCELLED since phase received from accepted and LogData's current phase doesn't match.");
                        return;
                    }
                    auto it = ld->cross_shard_consensus.prepare_consensus.accept_log.nodes_received_from.find(node);
                    if (it != ld->cross_shard_consensus.prepare_consensus.accept_log.nodes_received_from.end()) {
                        //logger_.log(logLevel::INFO, "[Func: SendAccepted] EXIT - Returning CANCELLED since accepted from node " + node + " is already processed.");
                        return;
                    }
                    ld->cross_shard_consensus.prepare_consensus.accept_log.nodes_received_from.insert(node);
                    ld->cross_shard_consensus.prepare_consensus.accept_log.accepted_received.push_back(make_shared<Accepted>(*accepted));
                    ld->cross_shard_consensus.prepare_consensus.accept_log.count_of_accepted_received++;
                    if (ld->cross_shard_consensus.prepare_consensus.accept_log.count_of_accepted_received>=nodeOrig.noOfFaultyNodes_ 
                        && !ld->cross_shard_consensus.prepare_consensus.accept_log.has_consensus) {
                        ld->cross_shard_consensus.prepare_consensus.accept_log.has_consensus = true;
                        ld->cross_shard_consensus.prepare_consensus.commit_log.commit = make_shared<Commit>(commit);
                        ld->cross_shard_consensus.prepare_consensus.is_committed = true;
                        ld->is_ready_to_execute = true;
                        ld->is_ready_to_release_locks = false;
                        call_execute = true;
                        send_commit = true;
                        if (ld->sender_side) {
                            if (ld->cross_shard_consensus.prepare_consensus.prepared_2pc != nullptr) {
                                if (ld->cross_shard_consensus.prepare_consensus.timer.is_running()) {
                                    ld->cross_shard_consensus.prepare_consensus.timer.stop();
                                }
                                ld->cross_shard_consensus.stage = "COMMIT";
                                
                                accept.mutable_ballot_number()->CopyFrom(accepted->ballot_number());
                                accept.set_sequence_number(seqNum);
                                accept.set_phase(COMMIT_CROSS_SHARD);
                                accept.mutable_request()->CopyFrom(accepted->request());
                                accept.set_is_no_op(accepted->is_no_op());
                                accept.set_node(nodeOrig.id_);
                                ld->cross_shard_consensus.commit_consensus.accept_log.accept= make_shared<Accept>(accept);
                                send_accept = true;
                            }
                        }
                        else {
                            prepared_2pc.set_timestamp(accepted->request().timestamp());
                            prepared_2pc.mutable_request()->CopyFrom(accepted->request());
                            prepared_2pc.set_node(nodeOrig.id_);
                            ld->cross_shard_consensus.prepare_consensus.prepared_2pc = make_shared<Prepared_2PC>(prepared_2pc);
                            send_prepared_2pc = true;
                        }
                    }
                }
                else if (accepted->phase()==COMMIT_CROSS_SHARD) {
                    if (ld->cross_shard_consensus.stage != "COMMIT") {
                        //logger_.log(logLevel::INFO, "[Func: SendAccepted] EXIT - Returning CANCELLED since phase received from accepted and LogData's current phase doesn't match.");
                        return;
                    }
                    auto it = ld->cross_shard_consensus.commit_consensus.accept_log.nodes_received_from.find(node);
                    if (it != ld->cross_shard_consensus.commit_consensus.accept_log.nodes_received_from.end()) {
                        //logger_.log(logLevel::INFO, "[Func: SendAccepted] EXIT - Returning CANCELLED since accepted from node " + node + " is already processed.");
                        return;
                    }
                    ld->cross_shard_consensus.commit_consensus.accept_log.nodes_received_from.insert(node);
                    ld->cross_shard_consensus.commit_consensus.accept_log.accepted_received.push_back(make_shared<Accepted>(*accepted));
                    ld->cross_shard_consensus.commit_consensus.accept_log.count_of_accepted_received++;
                    if (ld->cross_shard_consensus.commit_consensus.accept_log.count_of_accepted_received>=nodeOrig.noOfFaultyNodes_ 
                        && !ld->cross_shard_consensus.commit_consensus.accept_log.has_consensus) {
                        ld->cross_shard_consensus.commit_consensus.accept_log.has_consensus = true;
                        ld->cross_shard_consensus.commit_consensus.commit_log.commit = make_shared<Commit>(commit);
                        ld->cross_shard_consensus.commit_consensus.is_committed = true;
                        ld->is_ready_to_release_locks = true;
                        send_commit = true;

                        if (ld->sender_side) {
                            if (nodeOrig.iAmLeader_.load()) {
                                commit_2pc.set_timestamp(accepted->request().timestamp());
                                commit_2pc.mutable_request()->CopyFrom(accepted->request());
                                commit_2pc.set_node(nodeOrig.id_);
                                send_commit_2pc = true;
                                ld->cross_shard_consensus.commit_consensus.commit_2pc = make_shared<Commit_2PC>(commit_2pc);
                                ld->cross_shard_consensus.commit_consensus.timer.start(
                                    milliseconds(nodeOrig.timeout2PCMs_.load()),
                                    [this, sequence_number = seqNum]() {
                                        this->nodeOrig.handleCommit2PCTimerExpiry(sequence_number);
                                    });
                            }
                            if (ld->cross_shard_consensus.commit_consensus.ack_2pc != nullptr) {
                                if (ld->cross_shard_consensus.commit_consensus.timer.is_running()) {
                                    ld->cross_shard_consensus.commit_consensus.timer.stop();
                                }
                            }

                            if (ld->is_executed && nodeOrig.iAmLeader_.load()) {
                                {
                                    lock_guard<mutex> lk1(nodeOrig.clientTransactionsExecutionLogMx_);
                                    nodeOrig.clientTransactionsExecutionLog_[ld->request_digest] = ld->reply;
                                    //logger_.log(logLevel::DEBUG, "[Func: SendAccepted] STATE - Transaction logged for client");
                                }
                                send_reply = true;
                                reply = *ld->reply;
                            }
                        }
                        else {
                            
                            ack_2pc.set_timestamp(accepted->request().timestamp());
                            ack_2pc.mutable_request()->CopyFrom(accepted->request());
                            ack_2pc.set_node(nodeOrig.id_);
                            ld->cross_shard_consensus.commit_consensus.ack_2pc = make_shared<Ack_2PC>(ack_2pc);
                            send_ack_2pc = true;
                        }
                        
                        if (ld->is_executed) {
                            release_locks_and_delete_logs = true;
                            sender_side = ld->sender_side;
                            request_digest = ld->request_digest;
                            ld->locks_released = true;
                        }
                        else call_execute = true;
                    }
                }
                else if (accepted->phase()==ABORT_CROSS_SHARD) {
                    if (ld->cross_shard_consensus.stage != "ABORT") {
                        //logger_.log(logLevel::INFO, "[Func: SendAccepted] EXIT - Returning CANCELLED since phase received from accepted and LogData's current phase doesn't match.");
                        return;
                    }
                    auto it = ld->cross_shard_consensus.abort_consensus.accept_log.nodes_received_from.find(node);
                    if (it != ld->cross_shard_consensus.abort_consensus.accept_log.nodes_received_from.end()) {
                        //logger_.log(logLevel::INFO, "[Func: SendAccepted] EXIT - Returning CANCELLED since accepted from node " + node + " is already processed.");
                        return;
                    }
                    ld->cross_shard_consensus.abort_consensus.accept_log.nodes_received_from.insert(node);
                    ld->cross_shard_consensus.abort_consensus.accept_log.accepted_received.push_back(make_shared<Accepted>(*accepted));
                    ld->cross_shard_consensus.abort_consensus.accept_log.count_of_accepted_received++;
                    if (ld->cross_shard_consensus.abort_consensus.accept_log.count_of_accepted_received>=nodeOrig.noOfFaultyNodes_ 
                        && !ld->cross_shard_consensus.abort_consensus.accept_log.has_consensus) {
                        ld->cross_shard_consensus.abort_consensus.accept_log.has_consensus = true;
                        ld->cross_shard_consensus.abort_consensus.commit_log.commit = make_shared<Commit>(commit);
                        ld->cross_shard_consensus.abort_consensus.is_committed = true;
                        ld->is_ready_to_release_locks = true;
                        call_execute = true;
                        send_commit = true;
                        if (ld->is_executed) {
                            perform_undo = true; 
                        }
                        release_locks_and_delete_logs = true;
                        sender_side = ld->sender_side;
                        request_digest = ld->request_digest;
                        ld->locks_released = true;

                        if (ld->sender_side) {
                            nodeOrig.touchedDatapoints_.insert(ld->request->operation().transaction().sender());
                            if (ld->abort_sender && nodeOrig.iAmLeader_.load()) {
                                abort_2pc.set_timestamp(accepted->request().timestamp());
                                abort_2pc.mutable_request()->CopyFrom(accepted->request());
                                abort_2pc.set_node(nodeOrig.id_);
                                ld->cross_shard_consensus.abort_consensus.abort_2pc = make_shared<Abort_2PC>(abort_2pc);
                                send_abort_2pc = true;
                                ld->cross_shard_consensus.abort_consensus.timer.start(
                                    milliseconds(nodeOrig.timeout2PCMs_.load()),
                                    [this, seq = seqNum]() {
                                        this->nodeOrig.handleAbort2PCTimerExpiry(seq);
                                    });
                                sender_side = true;
                            }

                            if (nodeOrig.iAmLeader_.load()) {
                                reply.set_node(nodeOrig.id_);
                                {
                                    shared_lock lk(nodeOrig.ballotNumberMx_);
                                    reply.mutable_ballot_number()->set_term_number(nodeOrig.ballotNumber_.term_no());
                                    reply.mutable_ballot_number()->set_process_id(nodeOrig.ballotNumber_.process_id());
                                }
                                reply.set_timestamp(ld->request->timestamp());
                                reply.mutable_operation()->CopyFrom(ld->request->operation());
                                reply.set_successfully_processed(false);
                                reply.set_error_message("Abort");
                                ld->reply = make_shared<Reply>(reply);
                                {
                                    lock_guard<mutex> lk1(nodeOrig.clientTransactionsExecutionLogMx_);
                                    nodeOrig.clientTransactionsExecutionLog_[ld->request_digest] = ld->reply;
                                    //logger_.log(logLevel::DEBUG, "[Func: SendAccepted] STATE - Transaction logged for client");
                                }
                                send_reply = true;
                            }
                        }
                        else {
                            nodeOrig.touchedDatapoints_.insert(ld->request->operation().transaction().receiver());
                            if (ld->abort_sender) {
                                ack_2pc.set_timestamp(accepted->request().timestamp());
                                ack_2pc.mutable_request()->CopyFrom(accepted->request());
                                ack_2pc.set_node(nodeOrig.id_);
                                ld->cross_shard_consensus.abort_consensus.ack_2pc = make_shared<Ack_2PC>(ack_2pc);
                                send_ack_2pc = true;
                            }
                            else if (ld->abort_receiver) {
                                abort_2pc.set_timestamp(accepted->request().timestamp());
                                abort_2pc.mutable_request()->CopyFrom(accepted->request());
                                abort_2pc.set_node(nodeOrig.id_);
                                ld->cross_shard_consensus.abort_consensus.abort_2pc = make_shared<Abort_2PC>(abort_2pc);
                                send_abort_2pc = true;
                                sender_side = false;
                            }
                        }
                    }
                }
            }

            if (send_commit) {
                logger_.log(logLevel::MSG_IN, "[RPC: SendAccepted] - seqNUm - "+ to_string(seqNum) + "| Branch : send_commit = true. Commit message: "+commit.DebugString());
                nodeOrig.broadcastCommit(commit);
            }

            if (send_commit_2pc) {
                //logger_.log(logLevel::MSG_IN, "[RPC: SendAccepted] - seqNUm - "+ to_string(seqNum) + "| Branch : send_commit_2pc = true. Commit_2PC message: "+commit_2pc.DebugString());
                auto* call = new MainNode::AsyncNodeCall;
                call->response_reader = nodeOrig.nodes_[nodeOrig.clusters_[nodeOrig.datapointToClusterMapping_[accepted->request().operation().transaction().receiver()]].leader_node_id].nodeStub->AsyncSendCommit2PC(&call->context, commit_2pc, &nodeOrig.cq_);
                call->response_reader->Finish(&call->reply, &call->status, (void*)call);
            }

            if (send_accept) {
                //logger_.log(logLevel::MSG_IN, "[RPC: SendAccepted] - seqNUm - "+ to_string(seqNum) + "| Branch : send_accept = true. Accept message: "+ accept.DebugString());
                nodeOrig.broadcastAccept(accept);
            }

            if (send_prepared_2pc) {
                //logger_.log(logLevel::MSG_IN, "[RPC: SendAccepted] - seqNUm - "+ to_string(seqNum) + "| Branch : send_prepared_2pc = true. Prepared_2PC message: "+prepared_2pc.DebugString());
                auto* call = new MainNode::AsyncNodeCall;
                call->response_reader = nodeOrig.nodes_[nodeOrig.clusters_[nodeOrig.datapointToClusterMapping_[accepted->request().operation().transaction().sender()]].leader_node_id].nodeStub->AsyncSendPrepared2PC(&call->context, prepared_2pc, &nodeOrig.cq_);
                call->response_reader->Finish(&call->reply, &call->status, (void*)call);
            }

            if (send_reply) {
                //logger_.log(logLevel::MSG_IN, "[RPC: SendAccepted] - seqNUm - "+ to_string(seqNum) + "| Branch : send_reply = true. Reply message: "+reply.DebugString());
                nodeOrig.sendReplyToClient(reply);
            }

            if (send_ack_2pc) {
                //logger_.log(logLevel::MSG_IN, "[RPC: SendAccepted] - seqNUm - "+ to_string(seqNum) + "| Branch : send_ack_2pc = true. Ack_2PC message: "+ack_2pc.DebugString());
                auto* call = new MainNode::AsyncNodeCall;
                call->response_reader = nodeOrig.nodes_[nodeOrig.clusters_[nodeOrig.datapointToClusterMapping_[accepted->request().operation().transaction().sender()]].leader_node_id].nodeStub->AsyncSendAck2PC(&call->context, ack_2pc, &nodeOrig.cq_);
                call->response_reader->Finish(&call->reply, &call->status, (void*)call);
            }

            if (perform_undo) {
                //logger_.log(logLevel::MSG_IN, "[RPC: SendAccepted] - seqNUm - "+ to_string(seqNum) + "| Branch : perform_undo = true.");
                nodeOrig.performUndo(seqNum, request_digest);
            }

            if (release_locks_and_delete_logs) {
                //logger_.log(logLevel::MSG_IN, "[RPC: SendAccepted] - seqNUm - "+ to_string(seqNum) + "| Branch : release_locks_and_delete_logs = true.");
                if (sender_side) {
                    nodeOrig.dbAccess_.unlock_datapoint(accepted->request().operation().transaction().sender(), request_digest);
                    {
                        lock_guard<mutex> lk(nodeOrig.waitingForLockMx_);
                        auto q = nodeOrig.waitingForLock_[accepted->request().operation().transaction().sender()];
                        if (!q.empty()) {
                            auto request = q.front();
                            q.pop_front();
                            nodeOrig.threadPool_.enqueue([this, r = request]() {
                                this->nodeOrig.handleRequest(*r);;
                            });
                        }
                    }
                }
                else {
                    nodeOrig.dbAccess_.unlock_datapoint(accepted->request().operation().transaction().receiver(), request_digest);
                    {
                        lock_guard<mutex> lk(nodeOrig.waitingForLockMx_);
                        auto q = nodeOrig.waitingForLock_[accepted->request().operation().transaction().receiver()];
                        if (!q.empty()) {
                            auto request = q.front();
                            q.pop_front();
                            nodeOrig.threadPool_.enqueue([this, r = request]() {
                                this->nodeOrig.handleRequest(*r);;
                            });
                        }
                    }
                }
                //logger_.log(logLevel::MSG_IN, "[RPC: SendAccepted] - seqNUm - "+ to_string(seqNum) + "| Calling stopTnTimer().");
                nodeOrig.stopTnTimer();
                if (nodeOrig.dbAccess_.delete_wal_log(seqNum, request_digest)) {
                    //logger_.log(logLevel::INFO, "[Func: SendAccepted] seqNUm - "+ to_string(seqNum) + "| WAL : Deleting all logs as transaction is executed and committed.");
                }
                {
                    lock_guard<mutex> lk(nodeOrig.awaitingLockReleaseHeapMx_);
                    nodeOrig.awaitingLockReleaseHeap_.erase(seqNum);
                    if ((nodeOrig.awaitingLockReleaseHeap_.empty() || *nodeOrig.awaitingLockReleaseHeap_.begin()>nodeOrig.nextCheckpointSequenceNumber_.load()) 
                        && nodeOrig.lastExecutedSeqNum_.load()>=nodeOrig.nextCheckpointSequenceNumber_.load() 
                        && nodeOrig.nextCheckpointSequenceNumber_.load()>nodeOrig.lastCheckpointedSequenceNumber_.load()) {
                        nodeOrig.lastCheckpointedSequenceNumber_.store(nodeOrig.nextCheckpointSequenceNumber_.load());
                        nodeOrig.nextCheckpointSequenceNumber_.fetch_add(nodeOrig.checkpointInterval_.load());
                        nodeOrig.broadcastCheckpoint(nodeOrig.lastCheckpointedSequenceNumber_.load());
                    }
                }
            }

            if (send_abort_2pc) {
                //logger_.log(logLevel::MSG_IN, "[RPC: SendAccepted] - seqNUm - "+ to_string(seqNum) + "| Branch : send_abort_2pc = true. abort_2pc message: "+abort_2pc.DebugString());
                auto* call = new MainNode::AsyncNodeCall;
                string c;
                if (sender_side) c = nodeOrig.datapointToClusterMapping_[accepted->request().operation().transaction().receiver()];
                else  c = nodeOrig.datapointToClusterMapping_[accepted->request().operation().transaction().sender()];
                call->response_reader = nodeOrig.nodes_[nodeOrig.clusters_[c].leader_node_id].nodeStub->AsyncSendAbort2PC(&call->context, abort_2pc, &nodeOrig.cq_);
                call->response_reader->Finish(&call->reply, &call->status, (void*)call);
            }
            
            if (call_execute) {
                bool expected = false;
                if (nodeOrig.isExecutionInProgress_.compare_exchange_strong(expected, true)) {
                    //logger_.log(logLevel::DEBUG, "[Func: SendAccepted] Execution thread started.");
                    nodeOrig.executeThreadpool_.enqueue([this, sequence_number = seqNum]() {
                        this->nodeOrig.executeSequence(sequence_number);
                    });
                }
            }
            return;
        }

        grpc::Status SendAcceptedStream(grpc::ServerContext *context,
                                            grpc::ServerReader<Accepted>* reader,
                                            Empty *response) override 
        {
            Accepted accepted;
            while (reader->Read(&accepted)) {
                nodeOrig.threadPool_.enqueue([this, acceptedCopy = accepted]() {
                    this->SendAcceptedAbs(&acceptedCopy);
                });
            }
            return grpc::Status::OK;
        }

        void SendCommitAbs(const Commit *commit) 
        {
            logger_.log(logLevel::DEBUG, "[Func: SendCommit] ENTER - Received Commit RPC: "+ commit->DebugString());

            if (!nodeOrig.nodeStatus_.load()) {
                //logger_.log(logLevel::WARN, "[Func: SendCommit] Node inactive -> CANCELLED");
                return;
            }

            Ballot ballot_number(commit->ballot_number().term_number(), commit->ballot_number().process_id());
            bool update_promised_ballot_no = false;
            {
                shared_lock lk(nodeOrig.highestPromisedBallotNumberMx_);
                //logger_.log(logLevel::DEBUG, "[Func: SendCommit] Checking ballot_number vs highestPromisedBallotNumber_");

                if (ballot_number < nodeOrig.highestPromisedBallotNumber_) {
                    //logger_.log(logLevel::INFO, "[Func: SendCommit] Smaller ballot -> CANCELLED");
                    return;
                }
                update_promised_ballot_no = (ballot_number > nodeOrig.highestPromisedBallotNumber_);
            }

            if (update_promised_ballot_no) {
                unique_lock lk(nodeOrig.highestPromisedBallotNumberMx_);
                nodeOrig.highestPromisedBallotNumber_ = ballot_number;
                //logger_.log(logLevel::DEBUG, "[Func: SendCommit] Updated highestPromisedBallotNumber_");
            }
            

            bool update_term_no = false;
            {
                shared_lock lk(nodeOrig.ballotNumberMx_);
                update_term_no = (nodeOrig.ballotNumber_.term_no() != ballot_number.term_no());
            }
            if (update_term_no) {
                unique_lock lk(nodeOrig.ballotNumberMx_);
                //logger_.log(logLevel::DEBUG, "[Func: SendCommit] Updated local ballotNumber_");
                nodeOrig.ballotNumber_.set_term(ballot_number.term_no());
            }

            if (nodeOrig.iAmLeader_.load()) {
                //logger_.log(logLevel::DEBUG, "[Func: SendCommit] This node was leader -> resetting");

                nodeOrig.iAmLeader_.store(false);
                nodeOrig.stopTnTimer();
            }

            if (!nodeOrig.isLeaderKnown_.load()) {
                //logger_.log(logLevel::DEBUG, "[Func: SendCommit] Marking leader as known");
                nodeOrig.isLeaderKnown_.store(true);
            }

            bool update_leader_id = false;
            {
                shared_lock lk(nodeOrig.leaderIdMx_);
                update_leader_id = (nodeOrig.leaderId_ != commit->node());
            }
            if (update_leader_id) {
                unique_lock lk(nodeOrig.leaderIdMx_);
                nodeOrig.leaderId_ = commit->node();
            }

            string request_digest = nodeOrig.serializeDeterministic(commit->request());
            int seqNum = commit->sequence_number();
            //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] Computed request_digest");

            string node = commit->node();
            shared_ptr<MainNode::LogData> ld = nullptr;
            bool new_entry = false;
            //logger_.log(logLevel::MSG_IN, "[RPC: SendCommit] - seqNUm - "+ to_string(seqNum) + "| Trying to acquire lock for sequenceLogMx_.");
            {
                lock_guard<mutex> lk(nodeOrig.sequenceLogMx_);
                //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] Checking sequenceLog_ for existing entry");
                //logger_.log(logLevel::MSG_IN, "[RPC: SendCommit] - seqNUm - "+ to_string(seqNum) + "| Acquired lock for sequenceLogMx_.");

                auto it = nodeOrig.sequenceLog_.find(seqNum);
                if (it != nodeOrig.sequenceLog_.end()) {
                    ld = it->second;
                    //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] Found existing LogData");
                }
                else {
                    //logger_.log(logLevel::WARN, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] No existing LogData found -> creating new");
                    ld = make_shared<MainNode::LogData>();
                    ld->sequence_number = seqNum;
                    nodeOrig.sequenceLog_[seqNum] = ld;
                    new_entry = true;
                }
            }
            //logger_.log(logLevel::MSG_IN, "[RPC: SendCommit] - seqNUm - "+ to_string(seqNum) + "| Released lock for sequenceLogMx_.");

            if (new_entry || ld->request_digest != request_digest || ld->is_no_op != commit->is_no_op()) {
                //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] LogData mismatch or new entry -> updating metadata");

                {
                    lock_guard<mutex> lk(nodeOrig.acceptedRequestsMx_);
                    nodeOrig.acceptedRequests_.insert(request_digest);
                    //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] Inserted request_digest into acceptedRequests_");
                }

                bool acquire_lock = false;
                bool is_intra_shard = false;
                bool sender_side_ = false;
                {
                    lock_guard<mutex> lk(ld->mtx);
                    ld->ballot_number = ballot_number;

                    if (commit->is_no_op()) {
                        //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] is_no_op = true");
                        ld->is_intra_shard = true;
                        ld->is_no_op = true;
                        is_intra_shard = true;
                    }
                    else {
                        int sender = commit->request().operation().transaction().sender();
                        int receiver = commit->request().operation().transaction().receiver();

                        //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] Parsed sender=" + to_string(sender) + " receiver=" + to_string(receiver));

                        ld->request = make_shared<Request>(commit->request());
                        ld->request_digest = request_digest;

                        if (commit->phase() == INTRA_SHARD) {
                            //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] INTRA_SHARD commit");
                            // acquire_lock = true;
                            ld->is_intra_shard = true;
                            is_intra_shard = true;
                            int sender = commit->request().operation().transaction().sender();
                            int receiver = commit->request().operation().transaction().receiver();
                            while (!nodeOrig.dbAccess_.lock_datapoint(sender, receiver, request_digest)) {
                                //logger_.log(logLevel::INFO, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] LOOP: datapoints locked (INTRA_SHARD)");
                                sleep_for(milliseconds(20));
                            }
                        }
                        else {
                            //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] CROSS_SHARD commit");

                            ld->is_intra_shard = false;
                            is_intra_shard = false;
                            ld->sender_side = (nodeOrig.datapointToClusterMapping_[sender] == nodeOrig.clusterId_);
                            sender_side_ = ld->sender_side;
                            if (commit->phase() != ABORT_CROSS_SHARD) {
                                if (sender_side_) {
                                    int sender = commit->request().operation().transaction().sender();
                                    while (!nodeOrig.dbAccess_.lock_datapoint(sender, -1, request_digest)) {
                                        //logger_.log(logLevel::INFO, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] LOOP: sender datapoint locked");
                                        sleep_for(milliseconds(20));
                                    }
                                }
                                else {
                                    int receiver = commit->request().operation().transaction().receiver();
                                    while (!nodeOrig.dbAccess_.lock_datapoint(receiver, -1, ld->request_digest)) {
                                        //logger_.log(logLevel::INFO, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] LOOP: receiver datapoint locked");
                                        sleep_for(milliseconds(20));
                                    }
                                }
                            }

                            if (commit->phase() == PREPARE_CROSS_SHARD) {
                                ld->cross_shard_consensus.stage = "PREPARE";
                                //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] Set CROSS_SHARD stage=PREPARE");
                            }
                            else if (commit->phase() == COMMIT_CROSS_SHARD) {
                                ld->cross_shard_consensus.stage = "COMMIT";
                                //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] Set CROSS_SHARD stage=COMMIT");
                            }
                            else if (commit->phase() == ABORT_CROSS_SHARD) {
                                ld->cross_shard_consensus.stage = "ABORT";
                                //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] Set CROSS_SHARD stage=ABORT");
                            }
                        }
                        {
                            lock_guard<mutex> lk(nodeOrig.awaitingLockReleaseHeapMx_);
                            nodeOrig.awaitingLockReleaseHeap_.insert(seqNum);
                        }
                    }
                }

                if (!is_intra_shard) {
                    lock_guard<mutex> lk(nodeOrig.crossShardRequestToSeqNumMx_);
                    nodeOrig.crossShardRequestToSeqNum_[request_digest] = seqNum;
                    //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] crossShardRequestToSeqNum_ updated");
                }
            }
            bool release_locks_and_delete_logs = false;
            bool sender_side = false;
            bool send_reply = false;
            Reply reply;
            bool perform_undo = false;
            bool call_execute = false;
            {
                lock_guard<mutex> lk(ld->mtx);
                ld->ballot_number = ballot_number;
                //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] Applying commit phase logic");

                if (commit->phase() == INTRA_SHARD) {
                    //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] PHASE = INTRA_SHARD");

                    ld->intra_shard_consensus.commit_log.commit = make_shared<Commit>(*commit);
                    ld->intra_shard_consensus.is_committed = true;
                    ld->is_ready_to_execute = true;
                    ld->is_ready_to_release_locks = true;
                    call_execute = true;
                }
                else if (commit->phase() == PREPARE_CROSS_SHARD) {
                    //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] PHASE = PREPARE_CROSS_SHARD");

                    if (ld->cross_shard_consensus.stage == "ABORT") {
                        //logger_.log(logLevel::INFO, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] CANCELLED: Phase mismatch (expected PREPARE)");
                        return;
                    }

                    ld->cross_shard_consensus.prepare_consensus.commit_log.commit = make_shared<Commit>(*commit);
                    ld->cross_shard_consensus.prepare_consensus.is_committed = true;
                    ld->is_ready_to_execute = true;
                    if (!ld->cross_shard_consensus.commit_consensus.is_committed) ld->is_ready_to_release_locks = false;
                    call_execute = true;
                    //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] set is_committed to "+ (ld->cross_shard_consensus.prepare_consensus.is_committed? "true": "false")+".");
                    //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] set is_ready_to_execute to "+ (ld->is_ready_to_execute? "true": "false")+".");
                }
                else if (commit->phase() == COMMIT_CROSS_SHARD) {
                    //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] PHASE = COMMIT_CROSS_SHARD");

                    if (ld->cross_shard_consensus.stage == "ABORT") {
                        //logger_.log(logLevel::INFO, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] CANCELLED: Phase mismatch (expected COMMIT)");
                        return;
                    }

                    ld->cross_shard_consensus.stage = "COMMIT";
                    ld->cross_shard_consensus.commit_consensus.commit_log.commit = make_shared<Commit>(*commit);
                    ld->cross_shard_consensus.commit_consensus.is_committed = true;
                    ld->cross_shard_consensus.prepare_consensus.is_committed = true;
                    ld->is_ready_to_execute = true;
                    ld->is_ready_to_release_locks = true;

                    if (ld->is_executed) {
                        //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] Already executed -> releasing locks");
                        release_locks_and_delete_logs = true;
                        sender_side = ld->sender_side;
                        ld->locks_released = true;
                        reply = *ld->reply;
                        send_reply = true;
                    }
                    else {
                        call_execute = true;
                    }
                }
                else if (commit->phase() == ABORT_CROSS_SHARD) {
                    //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] PHASE = ABORT_CROSS_SHARD");

                    if (ld->cross_shard_consensus.stage == "COMMIT") {
                        //logger_.log(logLevel::INFO, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] CANCELLED: Phase mismatch (expected ABORT)");
                        return;
                    }

                    ld->cross_shard_consensus.stage = "ABORT";
                    ld->cross_shard_consensus.abort_consensus.commit_log.commit = make_shared<Commit>(*commit);
                    ld->cross_shard_consensus.abort_consensus.is_committed = true;
                    ld->is_ready_to_release_locks = true;
                    call_execute = true;

                    // {
                    //     lock_guard<mutex> lk(nodeOrig.acceptedRequestsMx_);
                    //     nodeOrig.acceptedRequests_.erase(request_digest);
                    // }

                    if (ld->is_executed) {
                        //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] Already executed -> performing UNDO");
                        perform_undo = true;
                    }
                    ld->locks_released = true;
                    release_locks_and_delete_logs = true;
                    sender_side = ld->sender_side;
                }
            }

            if (perform_undo) {
                //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] Branch : perform_undo = true.");
                nodeOrig.performUndo(seqNum, request_digest);
            }

            if (release_locks_and_delete_logs) {
                //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] Branch : release_locks_and_delete_logs = true.");
                if (sender_side) {
                    //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] Branch : sender_side = true.");
                    nodeOrig.dbAccess_.unlock_datapoint(
                                commit->request().operation().transaction().sender(),
                                ld->request_digest);
                }
                else {
                    //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] Branch : sender_side = false.");
                    nodeOrig.dbAccess_.unlock_datapoint(
                                commit->request().operation().transaction().receiver(),
                                ld->request_digest);
                }
                //logger_.log(logLevel::MSG_IN, "[RPC: SendCommit] - seqNUm - "+ to_string(seqNum) + "| Calling stopTnTimer()");
                nodeOrig.stopTnTimer();
                if (nodeOrig.dbAccess_.delete_wal_log(seqNum, ld->request_digest)) {
                    //logger_.log(logLevel::INFO, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] WAL: Deleted logs after COMMIT");
                }
                {
                    lock_guard<mutex> lk(nodeOrig.awaitingLockReleaseHeapMx_);
                    nodeOrig.awaitingLockReleaseHeap_.erase(seqNum);
                    if ((nodeOrig.awaitingLockReleaseHeap_.empty() || *nodeOrig.awaitingLockReleaseHeap_.begin()>nodeOrig.nextCheckpointSequenceNumber_.load()) 
                        && nodeOrig.lastExecutedSeqNum_.load()>=nodeOrig.nextCheckpointSequenceNumber_.load() 
                        && nodeOrig.nextCheckpointSequenceNumber_.load()>nodeOrig.lastCheckpointedSequenceNumber_.load()) {
                        nodeOrig.lastCheckpointedSequenceNumber_.store(nodeOrig.nextCheckpointSequenceNumber_.load());
                        nodeOrig.nextCheckpointSequenceNumber_.fetch_add(nodeOrig.checkpointInterval_.load());
                        nodeOrig.broadcastCheckpoint(nodeOrig.lastCheckpointedSequenceNumber_.load());
                    }
                }
            }

            if (send_reply) {
                //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] Branch : send_reply = true. Reply message: " + reply.DebugString());
                nodeOrig.sendReplyToClient(reply);
            }

            int old_val = nodeOrig.sequenceNumber_.load();
            while (true) {
                int desired = max(old_val, seqNum);
                if (nodeOrig.sequenceNumber_.compare_exchange_weak(old_val, desired)) {
                    //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] Updated sequenceNumber_ to " + to_string(desired));
                    break;
                }
            }

            // nodeOrig.startTnTimer();

            if (call_execute) {
                bool expected = false;
                logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] Calling execute function in thread.");
                if (nodeOrig.isExecutionInProgress_.compare_exchange_strong(expected, true)) {
                    //logger_.log(logLevel::DEBUG, "[Func: SendCommit] [seqNum=" + to_string(seqNum) + "] Execution thread launched");

                    nodeOrig.executeThreadpool_.enqueue([this, sequence_number = seqNum]() {
                        this->nodeOrig.executeSequence(sequence_number);
                    });
                }
            }

        }

        grpc::Status SendCommitStream(grpc::ServerContext *context,
                                            grpc::ServerReader<Commit>* reader,
                                            Empty *response) override
        {
            Commit commit;
            while (reader->Read(&commit)) {
                nodeOrig.threadPool_.enqueue([this, commitCopy = commit]() {
                    this->SendCommitAbs(&commitCopy);
                });
            }
            

            return grpc::Status::OK;
        }

        grpc::Status SendPrepared2PC(grpc::ServerContext *context,
                                            const Prepared_2PC *prepared_2pc,
                                            Empty *response) override
        {
            //logger_.log(logLevel::MSG_IN, "[RPC: SendPrepared2PC] - " + prepared_2pc->DebugString());
            if (!nodeOrig.nodeStatus_.load()) 
            {
                //logger_.log(logLevel::WARN, "[Func: SendPrepared2PC] BRANCH: nodeStatus_ -> false (server inactive)");
                //logger_.log(logLevel::INFO, "[Func: SendPrepared2PC] EXIT - Returning CANCELLED due to inactive node.");
                return grpc::Status::CANCELLED;
            }

            nodeOrig.clusters_[nodeOrig.nodes_[prepared_2pc->node()].cluster_id].leader_node_id = prepared_2pc->node();

            if (nodeOrig.iAmLeader_.load()) {
                string request_digest = nodeOrig.serializeDeterministic(prepared_2pc->request());
                int seqNum = -1;
                {
                    lock_guard<mutex> lg(nodeOrig.crossShardRequestToSeqNumMx_);
                    auto it = nodeOrig.crossShardRequestToSeqNum_.find(request_digest);
                    if (it != nodeOrig.crossShardRequestToSeqNum_.end()) {
                        seqNum = it->second;
                        //logger_.log(logLevel::DEBUG, "[Func: SendPrepared2PC] - seqNUm -  " + to_string(seqNum) + " BRANCH: Request received, checking the status.");
                    }
                }

                if (seqNum != -1) {
                    shared_ptr<MainNode::LogData> ld = nullptr;
                    //logger_.log(logLevel::MSG_IN, "[RPC: SendPrepared2PC] - seqNUm - "+ to_string(seqNum) + "| Trying to acquire lock for sequenceLogMx_.");
                    {
                        lock_guard<mutex> lk(nodeOrig.sequenceLogMx_);
                        //logger_.log(logLevel::MSG_IN, "[RPC: SendPrepared2PC] - seqNUm - "+ to_string(seqNum) + "| Acquired lock for sequenceLogMx_.");
                        ld = nodeOrig.sequenceLog_[seqNum];
                    }
                    //logger_.log(logLevel::MSG_IN, "[RPC: SendPrepared2PC] - seqNUm - "+ to_string(seqNum) + "| Released lock for sequenceLogMx_.");
                    Accept accept;
                    {
                        shared_lock lk(nodeOrig.ballotNumberMx_);
                        accept.mutable_ballot_number()->set_term_number(nodeOrig.ballotNumber_.term_no());
                        accept.mutable_ballot_number()->set_process_id(nodeOrig.ballotNumber_.process_id());
                    }
                    
                    accept.set_sequence_number(seqNum);
                    accept.set_phase(COMMIT_CROSS_SHARD);
                    accept.mutable_request()->CopyFrom(prepared_2pc->request());
                    accept.set_node(nodeOrig.id_);
                    bool send_accept = false;

                    Commit_2PC commit_2pc;
                    commit_2pc.set_timestamp(prepared_2pc->request().timestamp());
                    commit_2pc.mutable_request()->CopyFrom(prepared_2pc->request());
                    commit_2pc.set_node(nodeOrig.id_);
                    bool send_commit_2pc = false;

                    Abort_2PC abort_2pc;
                    abort_2pc.set_timestamp(prepared_2pc->request().timestamp());
                    abort_2pc.mutable_request()->CopyFrom(prepared_2pc->request());
                    abort_2pc.set_node(nodeOrig.id_);
                    bool send_abort_2pc = false;

                    {
                        lock_guard<mutex> lk(ld->mtx);
                        if (ld->cross_shard_consensus.stage == "PREPARE") {
                            ld->cross_shard_consensus.prepare_consensus.prepared_2pc = make_shared<Prepared_2PC>(*prepared_2pc);
                            if (ld->cross_shard_consensus.prepare_consensus.is_committed)
                            {
                                //logger_.log(logLevel::DEBUG, "[Func: SendPrepared2PC] BRANCH: The PREPARE stage has committed, hence we can move further with COMMIT phase.");
                                if (ld->cross_shard_consensus.prepare_consensus.timer.is_running()) {
                                    ld->cross_shard_consensus.prepare_consensus.timer.stop();
                                }
                                ld->cross_shard_consensus.stage = "COMMIT";
                                accept.set_is_no_op(ld->is_no_op);
                                
                                ld->cross_shard_consensus.commit_consensus.accept_log.accept= make_shared<Accept>(accept);
                                send_accept = true;
                                
                                // ld->cross_shard_consensus.commit_consensus.commit_2pc = make_shared<Commit_2PC>(commit_2pc);
                                // send_commit_2pc = true;
                                
                                // ld->cross_shard_consensus.commit_consensus.timer.start(
                                //     milliseconds(nodeOrig.timeout2PCMs_.load()),
                                //     [this, sequence_number = seqNum]() {
                                //         this->nodeOrig.handleCommit2PCTimerExpiry(sequence_number);
                                //     });
                            }
                            
                        }
                        else if (ld->cross_shard_consensus.stage == "COMMIT" && ld->cross_shard_consensus.commit_consensus.is_committed) {
                            //logger_.log(logLevel::DEBUG, "[Func: SendPrepared2PC] BRANCH: The current stage is COMMIT and it is committed.");
                            send_commit_2pc = true;
                        }
                        else if (ld->cross_shard_consensus.stage == "ABORT" && ld->cross_shard_consensus.abort_consensus.is_committed) {
                            send_abort_2pc = true;
                        }
                        else {
                            //logger_.log(logLevel::DEBUG, "[Func: SendPrepared2PC] BRANCH: The PREPARE stage hasn't committed yet, hence cannot move further with COMMIT phase.");
                        }
                    }
                    if (send_accept) {
                        //logger_.log(logLevel::MSG_IN, "[RPC: SendPrepared2PC] - seqNUm - "+ to_string(seqNum) + " Branch : send_accept = true. Accept message: "+accept.DebugString());
                        nodeOrig.broadcastAccept(accept);
                    }
                    if (send_commit_2pc) {
                        //logger_.log(logLevel::MSG_IN, "[RPC: SendPrepared2PC] - seqNUm - "+ to_string(seqNum) + " Branch : send_commit_2pc = true. Commit_2PC message: "+commit_2pc.DebugString());
                        auto* call = new MainNode::AsyncNodeCall;
                        call->response_reader = nodeOrig.nodes_[nodeOrig.clusters_[nodeOrig.datapointToClusterMapping_[prepared_2pc->request().operation().transaction().receiver()]].leader_node_id].nodeStub->AsyncSendCommit2PC(&call->context, commit_2pc, &nodeOrig.cq_);
                        call->response_reader->Finish(&call->reply, &call->status, (void*)call);
                    }
                    if (send_abort_2pc) {
                        //logger_.log(logLevel::MSG_IN, "[RPC: SendPrepared2PC] - seqNUm - "+ to_string(seqNum) + " Branch : send_abort_2pc = true. Abort_2PC message: "+abort_2pc.DebugString());
                        auto* call = new MainNode::AsyncNodeCall;
                        call->response_reader = nodeOrig.nodes_[nodeOrig.clusters_[nodeOrig.datapointToClusterMapping_[prepared_2pc->request().operation().transaction().receiver()]].leader_node_id].nodeStub->AsyncSendAbort2PC(&call->context, abort_2pc, &nodeOrig.cq_);
                        call->response_reader->Finish(&call->reply, &call->status, (void*)call);
                    }
                }
                else {
                    //logger_.log(logLevel::DEBUG, "[Func: SendPrepared2PC] BRANCH: Received Prepared Request doesn't exist in the crossShardRequestToSeqNum_ map.");
                    return grpc::Status::CANCELLED;
                }
                return grpc::Status::OK;
            }
            
            if (nodeOrig.isLeaderKnown_.load()) {
                {
                    shared_lock lk(nodeOrig.leaderIdMx_);
                    auto* call = new MainNode::AsyncNodeCall;
                    call->response_reader = nodeOrig.nodes_[nodeOrig.leaderId_].nodeStub->AsyncSendPrepared2PC(&call->context, *prepared_2pc, &nodeOrig.cq_);
                    call->response_reader->Finish(&call->reply, &call->status, (void*)call);
                }
            }

            return grpc::Status::OK;
        }

        grpc::Status SendCommit2PC(grpc::ServerContext *context,
                                            const Commit_2PC *commit_2pc,
                                            Empty *response) override
        {
            //logger_.log(logLevel::MSG_IN, "[RPC: SendCommit2PC] - " + commit_2pc->DebugString());
            if (!nodeOrig.nodeStatus_.load()) 
            {
                //logger_.log(logLevel::WARN, "[Func: SendCommit2PC] BRANCH: nodeStatus_ -> false (server inactive)");
                //logger_.log(logLevel::INFO, "[Func: SendCommit2PC] EXIT - Returning CANCELLED due to inactive node.");
                return grpc::Status::CANCELLED;
            }

            nodeOrig.clusters_[nodeOrig.nodes_[commit_2pc->node()].cluster_id].leader_node_id = commit_2pc->node();

            if (nodeOrig.iAmLeader_.load()) {
                string request_digest = nodeOrig.serializeDeterministic(commit_2pc->request());
                int seqNum = -1;
                {
                    lock_guard<mutex> lg(nodeOrig.crossShardRequestToSeqNumMx_);
                    auto it = nodeOrig.crossShardRequestToSeqNum_.find(request_digest);
                    if (it != nodeOrig.crossShardRequestToSeqNum_.end()) {
                        //logger_.log(logLevel::DEBUG, "[Func: SendCommit2PC] BRANCH: Request received, checking the status.");
                        seqNum = it->second;
                    }
                }
                if (seqNum != -1) {
                    shared_ptr<MainNode::LogData> ld = nullptr;
                    //logger_.log(logLevel::MSG_IN, "[RPC: SendCommit2PC] - seqNUm - "+ to_string(seqNum) + "| Trying to acquire lock for sequenceLogMx_.");
                    {
                        lock_guard<mutex> lk(nodeOrig.sequenceLogMx_);
                        //logger_.log(logLevel::MSG_IN, "[RPC: SendCommit2PC] - seqNUm - "+ to_string(seqNum) + "| Acquired lock for sequenceLogMx_.");
                        ld = nodeOrig.sequenceLog_[seqNum];
                    }
                    //logger_.log(logLevel::MSG_IN, "[RPC: SendCommit2PC] - seqNUm - "+ to_string(seqNum) + "| Released lock for sequenceLogMx_.");
                    
                    Accept accept;
                    {
                        shared_lock lk(nodeOrig.ballotNumberMx_);
                        accept.mutable_ballot_number()->set_term_number(nodeOrig.ballotNumber_.term_no());
                        accept.mutable_ballot_number()->set_process_id(nodeOrig.ballotNumber_.process_id());
                    }
                    
                    accept.set_sequence_number(seqNum);
                    accept.set_phase(COMMIT_CROSS_SHARD);
                    accept.mutable_request()->CopyFrom(commit_2pc->request());
                    accept.set_node(nodeOrig.id_);
                    bool send_accept = false;

                    Ack_2PC ack_2pc;
                    bool send_ack_2pc = false;
                    
                    {
                        lock_guard<mutex> lk(ld->mtx);
                        if (ld->cross_shard_consensus.stage == "PREPARE") {
                            if (ld->cross_shard_consensus.prepare_consensus.is_committed)
                            {
                                //logger_.log(logLevel::DEBUG, "[Func: SendCommit2PC] - seqNUm - "+ to_string(seqNum) + " BRANCH: The PREPARE stage has committed, hence we can move further with COMMIT phase.");
                                ld->cross_shard_consensus.stage = "COMMIT";
                                accept.set_is_no_op(ld->is_no_op);
                                send_accept = true;
                                ld->cross_shard_consensus.commit_consensus.accept_log.accept= make_shared<Accept>(accept);
                            }
                            else {
                                //logger_.log(logLevel::DEBUG, "[Func: SendCommit2PC] - seqNUm - "+ to_string(seqNum) + " BRANCH: The PREPARE stage hasn't committed yet, hence cannot move further with COMMIT phase.");
                            }
                        }
                        else if (ld->cross_shard_consensus.stage == "COMMIT") {
                            //logger_.log(logLevel::DEBUG, "[Func: SendCommit2PC] - seqNUm - "+ to_string(seqNum) + " BRANCH: The current stage is COMMIT, hence checking if there is an ack ready.");
                            if (ld->cross_shard_consensus.commit_consensus.ack_2pc != nullptr) {
                                ack_2pc = *ld->cross_shard_consensus.commit_consensus.ack_2pc;
                                send_ack_2pc = true;
                            }
                        }
                        else {
                            //logger_.log(logLevel::DEBUG, "[Func: SendCommit2PC] BRANCH: The Cross Shard Consensus Phase is neither PREPARE nor COMMIT, hence can't process the COMMIT request.");
                            return grpc::Status::CANCELLED;
                        }
                    }

                    if (send_accept) {
                        //logger_.log(logLevel::DEBUG, "[Func: SendCommit2PC] - seqNUm - "+ to_string(seqNum) + " BRANCH: send_accept = true. Accept message: "+ accept.DebugString());
                        nodeOrig.broadcastAccept(accept);
                    }

                    if (send_ack_2pc) {
                        //logger_.log(logLevel::DEBUG, "[Func: SendCommit2PC] - seqNUm - "+ to_string(seqNum) + " BRANCH: send_ack_2pc = true. Ack_2PC message: "+ ack_2pc.DebugString());
                        auto* call = new MainNode::AsyncNodeCall;
                        call->response_reader = nodeOrig.nodes_[commit_2pc->node()].nodeStub->AsyncSendAck2PC(&call->context, ack_2pc, &nodeOrig.cq_);
                        call->response_reader->Finish(&call->reply, &call->status, (void*)call);
                    }
                }
                else {
                    //logger_.log(logLevel::DEBUG, "[Func: SendCommit2PC] BRANCH: Received COMMIT Request doesn't exist in the crossShardRequestToSeqNum_ map.");
                    return grpc::Status::CANCELLED;
                }
                return grpc::Status::OK;
            }
            
            if (nodeOrig.isLeaderKnown_.load()) {
                {
                    shared_lock lk(nodeOrig.leaderIdMx_);
                    auto* call = new MainNode::AsyncNodeCall;
                    call->response_reader = nodeOrig.nodes_[nodeOrig.leaderId_].nodeStub->AsyncSendCommit2PC(&call->context, *commit_2pc, &nodeOrig.cq_);
                    call->response_reader->Finish(&call->reply, &call->status, (void*)call);
                }
            }

            return grpc::Status::OK;
        }

        grpc::Status SendAbort2PC(grpc::ServerContext *context,
                                            const Abort_2PC *abort_2pc,
                                            Empty *response) override
        {
            //logger_.log(logLevel::MSG_IN, "[RPC: SendAbort2PC] - " + abort_2pc->DebugString());
            if (!nodeOrig.nodeStatus_.load())
            {
                //logger_.log(logLevel::WARN, "[Func: SendAbort2PC] BRANCH: nodeStatus_ -> false (server inactive)");
                //logger_.log(logLevel::INFO, "[Func: SendAbort2PC] EXIT - Returning CANCELLED due to inactive node.");
                return grpc::Status::CANCELLED;
            }

            nodeOrig.clusters_[nodeOrig.nodes_[abort_2pc->node()].cluster_id].leader_node_id = abort_2pc->node();

            if (nodeOrig.iAmLeader_.load()) {
                string request_digest = nodeOrig.serializeDeterministic(abort_2pc->request());
                int seqNum = -1;
                {
                    lock_guard<mutex> lg(nodeOrig.crossShardRequestToSeqNumMx_);
                    auto it = nodeOrig.crossShardRequestToSeqNum_.find(request_digest);
                    if (it != nodeOrig.crossShardRequestToSeqNum_.end()) {
                        //logger_.log(logLevel::DEBUG, "[Func: SendAbort2PC] BRANCH: Request received, checking the status.");
                        seqNum = it->second;
                    }
                }
                if (seqNum != -1) {
                    shared_ptr<MainNode::LogData> ld = nullptr;
                    //logger_.log(logLevel::MSG_IN, "[RPC: SendAbort2PC] - seqNUm - "+ to_string(seqNum) + "| Trying to acquire lock for sequenceLogMx_.");
                    {
                        lock_guard<mutex> lk(nodeOrig.sequenceLogMx_);
                        //logger_.log(logLevel::MSG_IN, "[RPC: SendAbort2PC] - seqNUm - "+ to_string(seqNum) + "| Acquired lock for sequenceLogMx_.");
                        ld = nodeOrig.sequenceLog_[seqNum];
                    }
                    Accept accept;
                    {
                        shared_lock lk(nodeOrig.ballotNumberMx_);
                        accept.mutable_ballot_number()->set_term_number(nodeOrig.ballotNumber_.term_no());
                        accept.mutable_ballot_number()->set_process_id(nodeOrig.ballotNumber_.process_id());
                    }
                    accept.set_sequence_number(seqNum);
                    accept.set_phase(ABORT_CROSS_SHARD);
                    accept.mutable_request()->CopyFrom(abort_2pc->request());
                    accept.set_node(nodeOrig.id_);
                    bool send_accept = false;

                    Ack_2PC ack_2pc;
                    bool send_ack_2pc = false;

                    //logger_.log(logLevel::MSG_IN, "[RPC: SendAbort2PC] - seqNUm - "+ to_string(seqNum) + "| Released lock for sequenceLogMx_.");
                    {
                        lock_guard<mutex> lk(ld->mtx);
                        if (ld->cross_shard_consensus.stage == "PREPARE") {
                            //logger_.log(logLevel::DEBUG, "[Func: SendAbort2PC] - seqNUm - "+ to_string(seqNum) + " BRANCH: The current stage is PREPARE, hence we can move further with ABORT phase.");
                            ld->cross_shard_consensus.stage = "ABORT";
                            // {
                            //     lock_guard<mutex> lg(nodeOrig.acceptedRequestsMx_);
                            //     nodeOrig.acceptedRequests_.erase(request_digest);
                            // }
                            accept.set_is_no_op(ld->is_no_op);
                            send_accept = true;
                            
                            ld->cross_shard_consensus.abort_consensus.accept_log.accept= make_shared<Accept>(accept);
                            if (ld->sender_side) {
                                ld->abort_receiver = true;
                            }
                            else ld->abort_sender = true;
                        }
                        else if (ld->cross_shard_consensus.stage == "ABORT") {
                            //logger_.log(logLevel::DEBUG, "[Func: SendAbort2PC] - seqNUm - "+ to_string(seqNum) + " BRANCH: The current stage is ABORT, hence checking if there is an ack ready.");
                            if (ld->cross_shard_consensus.abort_consensus.ack_2pc != nullptr) {
                                send_ack_2pc = true;
                                ack_2pc = *ld->cross_shard_consensus.abort_consensus.ack_2pc;
                            }
                        }
                        else {
                            //logger_.log(logLevel::DEBUG, "[Func: SendAbort2PC] - seqNUm - "+ to_string(seqNum) + " BRANCH: The Cross Shard Consensus Phase is neither PREPARE nor ABORT, hence can't process the ABORT request.");
                            return grpc::Status::CANCELLED;
                        }
                    }

                    if (send_accept) {
                        //logger_.log(logLevel::DEBUG, "[Func: SendAbort2PC] - seqNUm - "+ to_string(seqNum) + " BRANCH: send_accept = true. Accept message: "+accept.DebugString());
                        nodeOrig.broadcastAccept(accept);
                    }

                    if (send_ack_2pc) {
                        //logger_.log(logLevel::DEBUG, "[Func: SendAbort2PC] - seqNUm - "+ to_string(seqNum) + " BRANCH: send_ack_2pc = true. Ack_2PC message: "+ack_2pc.DebugString());
                        auto* call = new MainNode::AsyncNodeCall;
                        call->response_reader = nodeOrig.nodes_[abort_2pc->node()].nodeStub->AsyncSendAck2PC(&call->context, ack_2pc, &nodeOrig.cq_);
                        call->response_reader->Finish(&call->reply, &call->status, (void*)call);
                    }
                }
                else {
                    //logger_.log(logLevel::DEBUG, "[Func: SendAbort2PC] BRANCH: Received ABORT Request doesn't exist in the crossShardRequestToSeqNum_ map.");
                    return grpc::Status::CANCELLED;
                }
                return grpc::Status::OK;
            }
            
            if (nodeOrig.isLeaderKnown_.load()) {
                {
                    shared_lock lk(nodeOrig.leaderIdMx_);
                    auto* call = new MainNode::AsyncNodeCall;
                    call->response_reader = nodeOrig.nodes_[nodeOrig.leaderId_].nodeStub->AsyncSendAbort2PC(&call->context, *abort_2pc, &nodeOrig.cq_);
                    call->response_reader->Finish(&call->reply, &call->status, (void*)call);
                }
                return grpc::Status::OK;
            }

            return grpc::Status::OK;
        }

        grpc::Status SendAck2PC(grpc::ServerContext *context,
                                            const Ack_2PC *ack_2pc,
                                            Empty *response) override
        {
            //logger_.log(logLevel::MSG_IN, "[RPC: SendAck2PC] - " + ack_2pc->DebugString());
            if (!nodeOrig.nodeStatus_.load())
            {
                //logger_.log(logLevel::WARN, "[Func: SendAck2PC] BRANCH: nodeStatus_ -> false (server inactive)");
                //logger_.log(logLevel::INFO, "[Func: SendAck2PC] EXIT - Returning CANCELLED due to inactive node.");
                return grpc::Status::CANCELLED;
            }

            nodeOrig.clusters_[nodeOrig.nodes_[ack_2pc->node()].cluster_id].leader_node_id = ack_2pc->node();

            if (nodeOrig.iAmLeader_.load()) {
                string request_digest = nodeOrig.serializeDeterministic(ack_2pc->request());
                int seqNum = -1;
                {
                    lock_guard<mutex> lg(nodeOrig.crossShardRequestToSeqNumMx_);
                    auto it = nodeOrig.crossShardRequestToSeqNum_.find(request_digest);
                    if (it != nodeOrig.crossShardRequestToSeqNum_.end()) {
                        //logger_.log(logLevel::DEBUG, "[Func: SendAck2PC] BRANCH: Request received, checking the status.");
                        seqNum = it->second;
                    }
                }
                if (seqNum != -1) {
                    shared_ptr<MainNode::LogData> ld = nullptr;
                    //logger_.log(logLevel::MSG_IN, "[RPC: SendAck2PC] - seqNUm - "+ to_string(seqNum) + "| Trying to acquire lock for sequenceLogMx_.");
                    {
                        lock_guard<mutex> lk(nodeOrig.sequenceLogMx_);
                        //logger_.log(logLevel::MSG_IN, "[RPC: SendAck2PC] - seqNUm - "+ to_string(seqNum) + "| Acquired lock for sequenceLogMx_.");
                        ld = nodeOrig.sequenceLog_[seqNum];
                    }
                    //logger_.log(logLevel::MSG_IN, "[RPC: SendAck2PC] - seqNUm - "+ to_string(seqNum) + "| Released lock for sequenceLogMx_.");
                    
                    {
                        lock_guard<mutex> lk(ld->mtx);
                        if (ld->cross_shard_consensus.stage == "COMMIT") {
                            //logger_.log(logLevel::DEBUG, "[Func: SendAck2PC] - seqNUm - "+ to_string(seqNum) + " BRANCH: The current stage is COMMIT, hence we can move further with ACK phase.");
                            ld->cross_shard_consensus.commit_consensus.ack_2pc= make_shared<Ack_2PC>(*ack_2pc);
                            if (ld->cross_shard_consensus.commit_consensus.timer.is_running()) ld->cross_shard_consensus.commit_consensus.timer.stop();
                        }
                        else if (ld->cross_shard_consensus.stage == "ABORT") {
                            //logger_.log(logLevel::DEBUG, "[Func: SendAck2PC] - seqNUm - "+ to_string(seqNum) + " BRANCH: The current stage is ABORT, hence we can move further with ACK phase.");
                            ld->cross_shard_consensus.abort_consensus.ack_2pc= make_shared<Ack_2PC>(*ack_2pc);
                            if (ld->cross_shard_consensus.abort_consensus.timer.is_running()) ld->cross_shard_consensus.abort_consensus.timer.stop();
                        }
                        else {
                            //logger_.log(logLevel::DEBUG, "[Func: SendAck2PC] - seqNUm - "+ to_string(seqNum) + " BRANCH: The Cross Shard Consensus Phase is neither COMMIT nor ABORT, hence can't process the ACK request.");
                            return grpc::Status::CANCELLED;
                        }
                    }
                }
                else {
                    //logger_.log(logLevel::DEBUG, "[Func: SendAck2PC] BRANCH: Received ACK Request doesn't exist in the crossShardRequestToSeqNum_ map.");
                    return grpc::Status::CANCELLED;
                }
                return grpc::Status::OK;
            }
            
            if (nodeOrig.isLeaderKnown_.load()) {
                {
                    shared_lock lk(nodeOrig.leaderIdMx_);
                    auto* call = new MainNode::AsyncNodeCall;
                    call->response_reader = nodeOrig.nodes_[nodeOrig.leaderId_].nodeStub->AsyncSendAck2PC(&call->context, *ack_2pc, &nodeOrig.cq_);
                    call->response_reader->Finish(&call->reply, &call->status, (void*)call);
                }
                return grpc::Status::OK;
            }

            return grpc::Status::OK;
        }
        
        grpc::Status SendPromise(grpc::ServerContext *context,
                                            const Promise *promise,
                                            Empty *response) override
        {
            logger_.log(logLevel::MSG_IN, "[RPC: SendPromise] - " + promise->DebugString());
            if (!nodeOrig.nodeStatus_.load()) 
            {
                //logger_.log(logLevel::WARN, "[Func: SendPromise] BRANCH: nodeStatus_ -> false (server inactive)");
                //logger_.log(logLevel::INFO, "[Func: SendPromise] EXIT - Returning CANCELLED due to inactive node.");
                return grpc::Status::CANCELLED;
            }

            Ballot ballot_number(promise->ballot_number().term_number(), promise->ballot_number().process_id());
            {
                shared_lock lk(nodeOrig.highestPromisedBallotNumberMx_);
                if (ballot_number != nodeOrig.highestPromisedBallotNumber_) {
                    //logger_.log(logLevel::INFO, "[Func: SendPromise] EXIT - Returning CANCELLED due to stale promise.");
                    return grpc::Status::CANCELLED;
                }
            }

            shared_ptr<MainNode::PrepareData> prepare_data = nullptr;
            {
                lock_guard<mutex> lk(nodeOrig.prepareLogMx_);
                auto it = nodeOrig.prepareLog_.find(ballot_number);
                if (it==nodeOrig.prepareLog_.end()) {
                    //logger_.log(logLevel::INFO, "[Func: SendPromise] EXIT - Returning CANCELLED due to no entry in Prepare Log with ballot number " + ballot_number.to_string() + ".");
                    return grpc::Status::CANCELLED;
                }
                else {
                    prepare_data = it->second;
                }
            }

            string node = promise->node();

            {
                lock_guard<mutex> lk(prepare_data->mtx);
                auto it = prepare_data->nodes_received_from.find(node);
                if (it != prepare_data->nodes_received_from.end()) {
                    //logger_.log(logLevel::INFO, "[Func: SendPromise] EXIT - Returning CANCELLED since promise from node " + node + " is already processed.");
                    return grpc::Status::CANCELLED;
                }

                prepare_data->promises_received.push_back(make_shared<Promise>(*promise));
                prepare_data->nodes_received_from.insert(node);
                prepare_data->count_of_promises_received++;

                if (prepare_data->count_of_promises_received>=nodeOrig.noOfFaultyNodes_ && !prepare_data->has_consensus) {
                    prepare_data->has_consensus = true;
                    NewView new_view = nodeOrig.createNewViewMessage(ballot_number, prepare_data->promises_received);
                    nodeOrig.iAmLeader_.store(true);
                    nodeOrig.isLeaderElectionInProgress_.store(false);

                    nodeOrig.threadPool_.enqueue([this, new_view_message = new_view]() {
                        this->nodeOrig.broadcastNewView(new_view_message);
                    });
                    for (const auto& it : new_view.accept_log()) {
                        auto seqNum = it.first;
                        auto accept_data = it.second;
                        bool call_execute = false;
                        string request_digest = nodeOrig.serializeDeterministic(accept_data.accept().request());
                        shared_ptr<MainNode::LogData> ld = nullptr;
                        //logger_.log(logLevel::MSG_IN, "[RPC: SendPromise] - seqNUm - "+ to_string(seqNum) + "| Trying to acquire lock for sequenceLogMx_.");
                        {
                            lock_guard<mutex> lk1(nodeOrig.sequenceLogMx_);
                            //logger_.log(logLevel::MSG_IN, "[RPC: SendPromise] - seqNUm - "+ to_string(seqNum) + "| Acquired lock for sequenceLogMx_.");
                            auto log_it = nodeOrig.sequenceLog_.find(seqNum);
                            if (log_it!=nodeOrig.sequenceLog_.end()) {
                                ld = log_it->second;
                            }
                            else {
                                ld = make_shared<MainNode::LogData>();
                                nodeOrig.sequenceLog_[seqNum] = ld;
                            }
                        }
                        //logger_.log(logLevel::MSG_IN, "[RPC: SendPromise] - seqNUm - "+ to_string(seqNum) + "| Released lock for sequenceLogMx_.");
                        {
                            lock_guard<mutex> lk1(ld->mtx);
                            if (accept_data.accept().phase() == INTRA_SHARD) {
                                if (!ld->is_intra_shard || ld->request_digest != request_digest
                                || ld->is_no_op!=accept_data.accept().is_no_op()) {
                                    if (accept_data.accept().is_no_op()) {
                                        ld->is_no_op = true;
                                        ld->request = nullptr;
                                        ld->request_digest.clear();
                                    }
                                    else {
                                        ld->is_no_op = false;
                                        ld->request = make_shared<Request>(accept_data.accept().request());
                                        ld->request_digest = request_digest;
                                        {
                                            lock_guard<mutex> lk2(nodeOrig.acceptedRequestsMx_);
                                            nodeOrig.acceptedRequests_.insert(ld->request_digest);
                                        }
                                    }
                                    ld->is_intra_shard = true;
                                    ld->sender_side = false;
                                    ld->abort_receiver = false;
                                    ld->abort_sender = false;
                                }

                                ld->ballot_number = Ballot(accept_data.accept().ballot_number().term_number(), accept_data.accept().ballot_number().process_id());
                                if (accept_data.is_committed()) {
                                    if (!ld->intra_shard_consensus.is_committed) {
                                        ld->intra_shard_consensus.is_committed = true;
                                        ld->is_ready_to_execute = true;
                                        ld->is_ready_to_release_locks = true;
                                        call_execute = true;
                                    }
                                }
                                else {
                                    if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "START")) {
                                        //logger_.log(logLevel::DEBUG, "[Func: handleRequest] WAL: Transaction started.");
                                    }
                                    if (!ld->is_no_op) {
                                        nodeOrig.dbAccess_.lock_datapoint(ld->request->operation().transaction().sender(), ld->request->operation().transaction().receiver(), request_digest);
                                        if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", ld->request->operation().transaction().sender()) && nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", ld->request->operation().transaction().receiver())) {
                                            //logger_.log(logLevel::DEBUG, "[Func: handleRequest] WAL: Locks Acquired.");
                                        }
                                    }
                                    ld->intra_shard_consensus.accept_log.accepted_received.clear();
                                    ld->intra_shard_consensus.accept_log.count_of_accepted_received = 0;
                                    ld->intra_shard_consensus.accept_log.has_consensus = false;
                                    ld->intra_shard_consensus.accept_log.nodes_received_from.clear();
                                }
                                ld->intra_shard_consensus.accept_log.accept = make_shared<Accept>(accept_data.accept());
                            }
                            else {
                                {
                                    lock_guard<mutex> lk (nodeOrig.crossShardRequestToSeqNumMx_);
                                    nodeOrig.crossShardRequestToSeqNum_[request_digest] = seqNum;
                                }
                                if (ld->is_intra_shard || ld->request_digest != request_digest
                                || ld->is_no_op!=accept_data.accept().is_no_op()) {
                                    ld->is_no_op = false;
                                    ld->request = make_shared<Request>(accept_data.accept().request());
                                    ld->request_digest = request_digest;
                                    if (accept_data.accept().phase() != ABORT_CROSS_SHARD) {
                                        lock_guard<mutex> lk2(nodeOrig.acceptedRequestsMx_);
                                        nodeOrig.acceptedRequests_.insert(ld->request_digest);
                                    }
                                    ld->is_intra_shard = false;
                                    if (nodeOrig.datapointToClusterMapping_[accept_data.accept().request().operation().transaction().sender()]==nodeOrig.clusterId_)
                                        ld->sender_side = true;
                                    else ld->sender_side = false;
                                    ld->abort_receiver = false;
                                    ld->abort_sender = false;
                                }
                                
                                ld->ballot_number = Ballot(accept_data.accept().ballot_number().term_number(), accept_data.accept().ballot_number().process_id());
                                
                                if (accept_data.accept().phase() == PREPARE_CROSS_SHARD) {
                                    ld->cross_shard_consensus.stage= "PREPARE";
                                    ld->cross_shard_consensus.prepare_consensus.accept_log.accept = make_shared<Accept>(accept_data.accept());
                                    if (accept_data.is_committed()) {
                                        if (!ld->cross_shard_consensus.prepare_consensus.is_committed) {
                                            ld->cross_shard_consensus.prepare_consensus.is_committed = true;
                                            ld->is_ready_to_execute = true;
                                            ld->is_ready_to_release_locks = false;
                                            call_execute = true;
                                        }
                                        if (!ld->sender_side) {
                                            Prepared_2PC prepared_2pc;
                                            prepared_2pc.set_timestamp(accept_data.accept().request().timestamp());
                                            prepared_2pc.mutable_request()->CopyFrom(accept_data.accept().request());
                                            prepared_2pc.set_node(nodeOrig.id_);
                                            ld->cross_shard_consensus.prepare_consensus.prepared_2pc = make_shared<Prepared_2PC>(prepared_2pc);
                                            auto* call = new MainNode::AsyncNodeCall;
                                            call->response_reader = nodeOrig.nodes_[nodeOrig.clusters_[nodeOrig.datapointToClusterMapping_[accept_data.accept().request().operation().transaction().sender()]].leader_node_id].nodeStub->AsyncSendPrepared2PC(&call->context, prepared_2pc, &nodeOrig.cq_);
                                            call->response_reader->Finish(&call->reply, &call->status, (void*)call);
                                        }
                                    }
                                    else {
                                        ld->cross_shard_consensus.prepare_consensus.accept_log.accepted_received.clear();
                                        ld->cross_shard_consensus.prepare_consensus.accept_log.count_of_accepted_received = 0;
                                        ld->cross_shard_consensus.prepare_consensus.accept_log.has_consensus = false;
                                        ld->cross_shard_consensus.prepare_consensus.accept_log.nodes_received_from.clear();
                                        if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "START")) {
                                            //logger_.log(logLevel::DEBUG, "[Func: handleRequest] WAL: Transaction started.");
                                        }
                                        if (ld->sender_side) {
                                            nodeOrig.dbAccess_.lock_datapoint(accept_data.accept().request().operation().transaction().sender(), -1, request_digest);
                                            if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", accept_data.accept().request().operation().transaction().sender())) {
                                                //logger_.log(logLevel::DEBUG, "[Func: handleRequest] WAL: Locks Acquired.");
                                            }
                                        }
                                        else {
                                            nodeOrig.dbAccess_.lock_datapoint(accept_data.accept().request().operation().transaction().receiver(), -1, request_digest);
                                            if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", accept_data.accept().request().operation().transaction().receiver())) {
                                                //logger_.log(logLevel::DEBUG, "[Func: handleRequest] WAL: Locks Acquired.");
                                            }
                                        }
                                    }
                                    if (ld->sender_side) {
                                        Prepare_2PC prepare_2pc;
                                        prepare_2pc.set_timestamp(accept_data.accept().request().timestamp());
                                        prepare_2pc.mutable_request()->CopyFrom(accept_data.accept().request());
                                        prepare_2pc.set_node(nodeOrig.id_);
                                        ld->cross_shard_consensus.prepare_consensus.prepare_2pc = make_shared<Prepare_2PC>(prepare_2pc);
                                        auto* call = new MainNode::AsyncNodeCall;
                                        call->response_reader = nodeOrig.nodes_[nodeOrig.clusters_[nodeOrig.datapointToClusterMapping_[accept_data.accept().request().operation().transaction().receiver()]].leader_node_id].nodeStub->AsyncSendPrepare2PC(&call->context, prepare_2pc, &nodeOrig.cq_);
                                        call->response_reader->Finish(&call->reply, &call->status, (void*)call);

                                        ld->cross_shard_consensus.prepare_consensus.timer.start(milliseconds(static_cast<int>(nodeOrig.timeout2PCMs_.load()*0.4)),
                                            [this, sequence_number = seqNum]() {
                                                this->nodeOrig.handlePrepare2PCTimerExpiry(sequence_number, true);
                                            });
                                    }
                                }
                                else if (accept_data.accept().phase() == COMMIT_CROSS_SHARD) {
                                    ld->cross_shard_consensus.stage= "COMMIT";
                                    ld->cross_shard_consensus.commit_consensus.accept_log.accept = make_shared<Accept>(accept_data.accept());
                                    if (accept_data.is_committed()) {
                                        if (!ld->cross_shard_consensus.commit_consensus.is_committed) {
                                            ld->cross_shard_consensus.commit_consensus.is_committed = true;
                                            ld->is_ready_to_release_locks = true;
                                            if (ld->is_executed) {
                                                if (ld->sender_side) nodeOrig.dbAccess_.unlock_datapoint(accept_data.accept().request().operation().transaction().sender(), ld->request_digest);
                                                else nodeOrig.dbAccess_.unlock_datapoint(accept_data.accept().request().operation().transaction().receiver(), ld->request_digest);
                                                ld->locks_released = true;
                                                if (nodeOrig.dbAccess_.delete_wal_log(seqNum, ld->request_digest)) {
                                                    //logger_.log(logLevel::INFO, "[Func: SendAccepted] WAL : Deleting all logs as transaction is executed and committed.");
                                                }
                                                //logger_.log(logLevel::INFO, "[RPC: SendPromise] - seqNUm - "+ to_string(seqNum) + "| Calling stopTnTimer().");
                                                nodeOrig.stopTnTimer();
                                            }
                                            else call_execute = true;
                                        }
                                        if (!ld->sender_side) {
                                            Ack_2PC ack_2pc;
                                            ack_2pc.set_timestamp(accept_data.accept().request().timestamp());
                                            ack_2pc.mutable_request()->CopyFrom(accept_data.accept().request());
                                            ack_2pc.set_node(nodeOrig.id_);
                                            ld->cross_shard_consensus.commit_consensus.ack_2pc = make_shared<Ack_2PC>(ack_2pc);
                                            auto* call = new MainNode::AsyncNodeCall;
                                            call->response_reader = nodeOrig.nodes_[nodeOrig.clusters_[nodeOrig.datapointToClusterMapping_[accept_data.accept().request().operation().transaction().sender()]].leader_node_id].nodeStub->AsyncSendAck2PC(&call->context, ack_2pc, &nodeOrig.cq_);
                                            call->response_reader->Finish(&call->reply, &call->status, (void*)call);
                                        }
                                    }
                                    else {
                                        ld->cross_shard_consensus.commit_consensus.accept_log.accepted_received.clear();
                                        ld->cross_shard_consensus.commit_consensus.accept_log.count_of_accepted_received = 0;
                                        ld->cross_shard_consensus.commit_consensus.accept_log.has_consensus = false;
                                        ld->cross_shard_consensus.commit_consensus.accept_log.nodes_received_from.clear();
                                        if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "START")) {
                                            //logger_.log(logLevel::DEBUG, "[Func: handleRequest] WAL: Transaction started.");
                                        }
                                        if (ld->sender_side) {
                                            nodeOrig.dbAccess_.lock_datapoint(accept_data.accept().request().operation().transaction().sender(), -1, request_digest);
                                            if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", accept_data.accept().request().operation().transaction().sender())) {
                                                //logger_.log(logLevel::DEBUG, "[Func: handleRequest] WAL: Locks Acquired.");
                                            }
                                        }
                                        else {
                                            nodeOrig.dbAccess_.lock_datapoint(accept_data.accept().request().operation().transaction().receiver(), -1, request_digest);
                                            if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", accept_data.accept().request().operation().transaction().receiver())) {
                                                //logger_.log(logLevel::DEBUG, "[Func: handleRequest] WAL: Locks Acquired.");
                                            }
                                        }
                                    }
                                    if (ld->sender_side) {
                                        Commit_2PC commit_2pc;
                                        commit_2pc.set_timestamp(accept_data.accept().request().timestamp());
                                        commit_2pc.mutable_request()->CopyFrom(accept_data.accept().request());
                                        commit_2pc.set_node(nodeOrig.id_);
                                        ld->cross_shard_consensus.commit_consensus.commit_2pc = make_shared<Commit_2PC>(commit_2pc);
                                        auto* call = new MainNode::AsyncNodeCall;
                                        call->response_reader = nodeOrig.nodes_[nodeOrig.clusters_[nodeOrig.datapointToClusterMapping_[accept_data.accept().request().operation().transaction().receiver()]].leader_node_id].nodeStub->AsyncSendCommit2PC(&call->context, commit_2pc, &nodeOrig.cq_);
                                        call->response_reader->Finish(&call->reply, &call->status, (void*)call);

                                        ld->cross_shard_consensus.commit_consensus.timer.start(milliseconds(nodeOrig.timeout2PCMs_.load()),
                                            [this, sequence_number = seqNum]() {
                                                this->nodeOrig.handleCommit2PCTimerExpiry(sequence_number);
                                            });
                                    }
                                }
                                else if (accept_data.accept().phase() == ABORT_CROSS_SHARD) {
                                    ld->cross_shard_consensus.stage= "ABORT";
                                    ld->cross_shard_consensus.abort_consensus.accept_log.accept = make_shared<Accept>(accept_data.accept());
                                    ld->abort_receiver = accept_data.abort_receiver();
                                    ld->abort_sender = accept_data.abort_sender();
                                    if (accept_data.is_committed()) {
                                        if (!ld->cross_shard_consensus.abort_consensus.is_committed) {
                                            ld->cross_shard_consensus.abort_consensus.is_committed = true;
                                            ld->is_ready_to_release_locks = true;
                                            call_execute = true;
                                            if (ld->is_executed) {
                                                nodeOrig.performUndo(seqNum, request_digest);
                                            }
                                            if (ld->sender_side) nodeOrig.dbAccess_.unlock_datapoint(accept_data.accept().request().operation().transaction().sender(), ld->request_digest);
                                            else nodeOrig.dbAccess_.unlock_datapoint(accept_data.accept().request().operation().transaction().receiver(), ld->request_digest);
                                            ld->locks_released = true;
                                            if (nodeOrig.dbAccess_.delete_wal_log(seqNum, ld->request_digest)) {
                                                //logger_.log(logLevel::INFO, "[Func: SendAccepted] WAL : Deleting all logs as transaction is aborted.");
                                            }
                                            //logger_.log(logLevel::INFO, "[RPC: SendPromise] - seqNUm - "+ to_string(seqNum) + "| Calling stopTnTimer().");
                                            nodeOrig.stopTnTimer();
                                        }
                                        if (!ld->sender_side) {
                                            if (ld->abort_sender) {
                                                Ack_2PC ack_2pc;
                                                ack_2pc.set_timestamp(accept_data.accept().request().timestamp());
                                                ack_2pc.mutable_request()->CopyFrom(accept_data.accept().request());
                                                ack_2pc.set_node(nodeOrig.id_);
                                                ld->cross_shard_consensus.abort_consensus.ack_2pc = make_shared<Ack_2PC>(ack_2pc);
                                                auto* call = new MainNode::AsyncNodeCall;
                                                call->response_reader = nodeOrig.nodes_[nodeOrig.clusters_[nodeOrig.datapointToClusterMapping_[accept_data.accept().request().operation().transaction().sender()]].leader_node_id].nodeStub->AsyncSendAck2PC(&call->context, ack_2pc, &nodeOrig.cq_);
                                                call->response_reader->Finish(&call->reply, &call->status, (void*)call);
                                            }
                                            else if (ld->abort_receiver) {
                                                Abort_2PC abort_2pc;
                                                abort_2pc.set_timestamp(accept_data.accept().request().timestamp());
                                                abort_2pc.mutable_request()->CopyFrom(accept_data.accept().request());
                                                abort_2pc.set_node(nodeOrig.id_);
                                                ld->cross_shard_consensus.abort_consensus.abort_2pc = make_shared<Abort_2PC>(abort_2pc);
                                                auto* call = new MainNode::AsyncNodeCall;
                                                call->response_reader = nodeOrig.nodes_[nodeOrig.clusters_[nodeOrig.datapointToClusterMapping_[accept_data.accept().request().operation().transaction().sender()]].leader_node_id].nodeStub->AsyncSendAbort2PC(&call->context, abort_2pc, &nodeOrig.cq_);
                                                call->response_reader->Finish(&call->reply, &call->status, (void*)call);
                                            }
                                        }
                                    }
                                    else {
                                        ld->cross_shard_consensus.abort_consensus.accept_log.accepted_received.clear();
                                        ld->cross_shard_consensus.abort_consensus.accept_log.count_of_accepted_received = 0;
                                        ld->cross_shard_consensus.abort_consensus.accept_log.has_consensus = false;
                                        ld->cross_shard_consensus.abort_consensus.accept_log.nodes_received_from.clear();
                                        if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "START")) {
                                            //logger_.log(logLevel::DEBUG, "[Func: handleRequest] WAL: Transaction started.");
                                        }
                                        if (ld->sender_side) {
                                            nodeOrig.dbAccess_.lock_datapoint(accept_data.accept().request().operation().transaction().sender(), -1, request_digest);
                                            if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", accept_data.accept().request().operation().transaction().sender())) {
                                                //logger_.log(logLevel::DEBUG, "[Func: handleRequest] WAL: Locks Acquired.");
                                            }
                                        }
                                        else {
                                            nodeOrig.dbAccess_.lock_datapoint(accept_data.accept().request().operation().transaction().receiver(), -1, request_digest);
                                            if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", accept_data.accept().request().operation().transaction().receiver())) {
                                                //logger_.log(logLevel::DEBUG, "[Func: handleRequest] WAL: Locks Acquired.");
                                            }
                                        }
                                    }
                                    if (ld->sender_side) {
                                        if (ld->abort_sender) {
                                            Abort_2PC abort_2pc;
                                            abort_2pc.set_timestamp(accept_data.accept().request().timestamp());
                                            abort_2pc.mutable_request()->CopyFrom(accept_data.accept().request());
                                            abort_2pc.set_node(nodeOrig.id_);
                                            ld->cross_shard_consensus.abort_consensus.abort_2pc = make_shared<Abort_2PC>(abort_2pc);
                                            auto* call = new MainNode::AsyncNodeCall;
                                            call->response_reader = nodeOrig.nodes_[nodeOrig.clusters_[nodeOrig.datapointToClusterMapping_[accept_data.accept().request().operation().transaction().receiver()]].leader_node_id].nodeStub->AsyncSendAbort2PC(&call->context, abort_2pc, &nodeOrig.cq_);
                                            call->response_reader->Finish(&call->reply, &call->status, (void*)call);

                                            ld->cross_shard_consensus.abort_consensus.timer.start(milliseconds(nodeOrig.timeout2PCMs_.load()),
                                                [this, sequence_number = seqNum]() {
                                                    this->nodeOrig.handleAbort2PCTimerExpiry(sequence_number);
                                                });
                                        }
                                    }
                                }
                            }
                        }

                        if (call_execute) {
                            bool expected = false;
							if (nodeOrig.isExecutionInProgress_.compare_exchange_strong(expected, true)) {
                                //logger_.log(logLevel::DEBUG, "[Func: SendPromise] Execution thread started.");
								nodeOrig.executeThreadpool_.enqueue([this, sequence_number = seqNum]() {
									this->nodeOrig.executeSequence(sequence_number);
								});
							}
                        }
                    }
                    
                    if (nodeOrig.sequenceNumber_.load()==nodeOrig.lastExecutedSeqNum_.load()) {
                        //logger_.log(logLevel::INFO, "[RPC: SendPromise] Calling stopTnTimer().");
                        nodeOrig.stopTnTimer();
                    }
                    else {
                        //logger_.log(logLevel::INFO, "[RPC: SendPromise] Calling startTnTimer().");
                        nodeOrig.startTnTimer();
                    }

                    {
                        lock_guard<mutex> lk(nodeOrig.pendingRequestsMx_);
                        while (!nodeOrig.pendingRequests_.empty()) {
                            auto pr = nodeOrig.pendingRequests_.front();
                            nodeOrig.threadPool_.enqueue([this, requestCopy = pr]() {
                                this->nodeOrig.handleRequest(*requestCopy);
                            });
                            nodeOrig.pendingRequests_.pop_front();
                            //logger_.log(logLevel::INFO, "[RPC: SendPromise] Calling startTnTimer().");
                            nodeOrig.startTnTimer();
                        }
                    }
                }
            }

            return grpc::Status::OK;
        }
        
        grpc::Status SendNewView(grpc::ServerContext *context,
                                            const NewView *new_view,
                                            Empty *response) override
        {
            //logger_.log(logLevel::MSG_IN, "[RPC: SendNewView] - " + new_view->DebugString());
            nodeOrig.newViewMessageList_.push_back(new_view->DebugString());
            if (!nodeOrig.nodeStatus_.load()) 
            {
                //logger_.log(logLevel::WARN, "[Func: SendNewView] BRANCH: nodeStatus_ -> false (server inactive)");
                //logger_.log(logLevel::INFO, "[Func: SendNewView] EXIT - Returning CANCELLED due to inactive node.");
                return grpc::Status::CANCELLED;
            }

            Ballot ballot_number(new_view->ballot_number().term_number(), new_view->ballot_number().process_id());
            bool update_promised_ballot_no = false;
            {
                shared_lock lk(nodeOrig.highestPromisedBallotNumberMx_);
                if (ballot_number < nodeOrig.highestPromisedBallotNumber_) {
                    //logger_.log(logLevel::INFO, "[Func: SendNewView] EXIT - Returning CANCELLED due to smaller ballot number.");
                    return grpc::Status::CANCELLED;
                }
                update_promised_ballot_no = (ballot_number > nodeOrig.highestPromisedBallotNumber_);
            }
            if (update_promised_ballot_no) {
                unique_lock lk(nodeOrig.highestPromisedBallotNumberMx_);
                nodeOrig.highestPromisedBallotNumber_ = ballot_number;
            }


            bool update_term_no = false;
            {
                shared_lock lk(nodeOrig.ballotNumberMx_);
                update_term_no = (nodeOrig.ballotNumber_.term_no() != ballot_number.term_no());
            }
            if (update_term_no) {
                unique_lock lk(nodeOrig.ballotNumberMx_);
                //logger_.log(logLevel::DEBUG, "[Func: SendNewView] Updated local ballotNumber_");
                nodeOrig.ballotNumber_.set_term(ballot_number.term_no());
            }

            if (nodeOrig.iAmLeader_.load()) {
                nodeOrig.iAmLeader_.store(false);
            }
            //logger_.log(logLevel::INFO, "[Func: SendNewView] Calling stopTnTimer().");
            nodeOrig.stopTnTimer();

            if (!nodeOrig.isLeaderKnown_.load()) nodeOrig.isLeaderKnown_.store(true);
            bool update_leader_id = false;
            {
                shared_lock lk(nodeOrig.leaderIdMx_);
                update_leader_id = (nodeOrig.leaderId_ != new_view->node());
            }
            if (update_leader_id) {
                unique_lock lk(nodeOrig.leaderIdMx_);
                nodeOrig.leaderId_ = new_view->node();
            }

            if (new_view->last_checkpointed_sequence_number()>nodeOrig.lastCheckpointedSequenceNumber_.load()) {
                //code to add later to bring the state, and sync
            }
            int max_seq_num = -1;
            for (const auto& it : new_view->accept_log()) {
                auto seqNum = it.first;
                auto accept_data = it.second;
                bool call_execute = false;
                max_seq_num = max(seqNum, max_seq_num);
                string request_digest = nodeOrig.serializeDeterministic(accept_data.accept().request());
                Accepted accepted;
                accepted.set_node(nodeOrig.id_);
                accepted.mutable_ballot_number()->CopyFrom(accept_data.accept().ballot_number());
                accepted.set_sequence_number(seqNum);
                accepted.set_phase(accept_data.accept().phase());
                accepted.set_is_no_op(accept_data.accept().is_no_op());
                accepted.mutable_request()->CopyFrom(accept_data.accept().request());
                bool send_accepted = false;
                shared_ptr<MainNode::LogData> ld = nullptr;
                //logger_.log(logLevel::MSG_IN, "[RPC: SendNewView] - seqNUm - "+ to_string(seqNum) + "| Trying to acquire lock for sequenceLogMx_.");
                {
                    lock_guard<mutex> lk1(nodeOrig.sequenceLogMx_);
                    //logger_.log(logLevel::MSG_IN, "[RPC: SendNewView] - seqNUm - "+ to_string(seqNum) + "| Acquired lock for sequenceLogMx_.");
                    auto log_it = nodeOrig.sequenceLog_.find(seqNum);
                    if (log_it!=nodeOrig.sequenceLog_.end()) {
                        ld = log_it->second;
                    }
                    else {
                        ld = make_shared<MainNode::LogData>();
                        nodeOrig.sequenceLog_[seqNum] = ld;
                    }
                }
                //logger_.log(logLevel::MSG_IN, "[RPC: SendNewView] - seqNUm - "+ to_string(seqNum) + "| Released lock for sequenceLogMx_.");
                {
                    lock_guard<mutex> lk1(ld->mtx);
                    if (accept_data.accept().phase() == INTRA_SHARD) {
                        if (!ld->is_intra_shard || ld->request_digest != request_digest
                        || ld->is_no_op!=accept_data.accept().is_no_op()) {
                            if (accept_data.accept().is_no_op()) {
                                ld->is_no_op = true;
                                ld->request = nullptr;
                                ld->request_digest.clear();
                            }
                            else {
                                ld->is_no_op = false;
                                ld->request = make_shared<Request>(accept_data.accept().request());
                                ld->request_digest = request_digest;
                                {
                                    lock_guard<mutex> lk2(nodeOrig.acceptedRequestsMx_);
                                    nodeOrig.acceptedRequests_.insert(ld->request_digest);
                                }
                            }
                            ld->is_intra_shard = true;
                            ld->sender_side = false;
                            ld->abort_receiver = false;
                            ld->abort_sender = false;
                        }

                        ld->ballot_number = Ballot(accept_data.accept().ballot_number().term_number(), accept_data.accept().ballot_number().process_id());
                        if (accept_data.is_committed()) {
                            if (!ld->intra_shard_consensus.is_committed) {
                                ld->intra_shard_consensus.is_committed = true;
                                ld->is_ready_to_execute = true;
                                ld->is_ready_to_release_locks = true;
                                call_execute = true;
                            }
                        }
                        else {
                            if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "START")) {
                                //logger_.log(logLevel::DEBUG, "[Func: handleRequest] WAL: Transaction started.");
                            }
                            if (!ld->is_no_op) {
                                nodeOrig.dbAccess_.lock_datapoint(ld->request->operation().transaction().sender(), ld->request->operation().transaction().receiver(), request_digest);
                                if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", accept_data.accept().request().operation().transaction().sender()) &&
                                    nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", accept_data.accept().request().operation().transaction().receiver())) {
                                    //logger_.log(logLevel::DEBUG, "[Func: handleRequest] WAL: Locks Acquired.");
                                }
                            }
                            send_accepted = true;
                        }
                        ld->intra_shard_consensus.accept_log.accept = make_shared<Accept>(accept_data.accept());
                    }
                    else {
                        {
                            lock_guard<mutex> lk (nodeOrig.crossShardRequestToSeqNumMx_);
                            nodeOrig.crossShardRequestToSeqNum_[request_digest] = seqNum;
                        }
                        if (ld->is_intra_shard || ld->request_digest != request_digest
                        || ld->is_no_op!=accept_data.accept().is_no_op()) {
                            ld->is_no_op = false;
                            ld->request = make_shared<Request>(accept_data.accept().request());
                            ld->request_digest = request_digest;
                            if (accept_data.accept().phase() != ABORT_CROSS_SHARD) {
                                lock_guard<mutex> lk2(nodeOrig.acceptedRequestsMx_);
                                nodeOrig.acceptedRequests_.insert(ld->request_digest);
                            }
                            ld->is_intra_shard = false;
                            if (nodeOrig.datapointToClusterMapping_[accept_data.accept().request().operation().transaction().sender()]==nodeOrig.clusterId_)
                                ld->sender_side = true;
                            else ld->sender_side = false;
                            ld->abort_receiver = false;
                            ld->abort_sender = false;
                        }
                        
                        ld->ballot_number = Ballot(accept_data.accept().ballot_number().term_number(), accept_data.accept().ballot_number().process_id());
                        
                        if (accept_data.accept().phase() == PREPARE_CROSS_SHARD) {
                            ld->cross_shard_consensus.stage= "PREPARE";
                            ld->cross_shard_consensus.prepare_consensus.accept_log.accept = make_shared<Accept>(accept_data.accept());
                            if (accept_data.is_committed()) {
                                if (!ld->cross_shard_consensus.prepare_consensus.is_committed) {
                                    ld->cross_shard_consensus.prepare_consensus.is_committed = true;
                                    ld->is_ready_to_execute = true;
                                    ld->is_ready_to_release_locks = false;
                                    call_execute = true;
                                }
                            }
                            else {
                                if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "START")) {
                                    //logger_.log(logLevel::DEBUG, "[Func: handleRequest] WAL: Transaction started.");
                                }
                                if (ld->sender_side) {
                                    nodeOrig.dbAccess_.lock_datapoint(accept_data.accept().request().operation().transaction().sender(), -1, request_digest);
                                    if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", accept_data.accept().request().operation().transaction().sender())) {
                                        //logger_.log(logLevel::DEBUG, "[Func: handleRequest] WAL: Locks Acquired.");
                                    }
                                }
                                else {
                                    nodeOrig.dbAccess_.lock_datapoint(accept_data.accept().request().operation().transaction().receiver(), -1, request_digest);
                                    if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", accept_data.accept().request().operation().transaction().receiver())) {
                                        //logger_.log(logLevel::DEBUG, "[Func: handleRequest] WAL: Locks Acquired.");
                                    }
                                }
                                send_accepted = true;
                            }
                        }
                        else if (accept_data.accept().phase() == COMMIT_CROSS_SHARD) {
                            ld->cross_shard_consensus.stage= "COMMIT";
                            ld->cross_shard_consensus.commit_consensus.accept_log.accept = make_shared<Accept>(accept_data.accept());
                            if (accept_data.is_committed()) {
                                if (!ld->cross_shard_consensus.commit_consensus.is_committed) {
                                    ld->cross_shard_consensus.commit_consensus.is_committed = true;
                                    ld->is_ready_to_execute = true;
                                    ld->cross_shard_consensus.prepare_consensus.is_committed = true;
                                    ld->is_ready_to_release_locks = true;
                                    if (ld->is_executed) {
                                        if (ld->sender_side) nodeOrig.dbAccess_.unlock_datapoint(accept_data.accept().request().operation().transaction().sender(), ld->request_digest);
                                        else nodeOrig.dbAccess_.unlock_datapoint(accept_data.accept().request().operation().transaction().receiver(), ld->request_digest);
                                        ld->locks_released = true;
                                        if (nodeOrig.dbAccess_.delete_wal_log(seqNum, ld->request_digest)) {
                                            //logger_.log(logLevel::INFO, "[Func: SendAccepted] WAL : Deleting all logs as transaction is executed and committed.");
                                        }
                                        //logger_.log(logLevel::INFO, "[Func: SendNewView] Calling stopTnTimer().");
                                        nodeOrig.stopTnTimer();
                                    }
                                    else call_execute = true;
                                }
                            }
                            else {
                                if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "START")) {
                                    //logger_.log(logLevel::DEBUG, "[Func: handleRequest] WAL: Transaction started.");
                                }
                                if (ld->sender_side) {
                                    nodeOrig.dbAccess_.lock_datapoint(accept_data.accept().request().operation().transaction().sender(), -1, request_digest);
                                    if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", accept_data.accept().request().operation().transaction().sender())) {
                                        //logger_.log(logLevel::DEBUG, "[Func: handleRequest] WAL: Locks Acquired.");
                                    }
                                }
                                else {
                                    nodeOrig.dbAccess_.lock_datapoint(accept_data.accept().request().operation().transaction().receiver(), -1, request_digest);
                                    if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", accept_data.accept().request().operation().transaction().receiver())) {
                                        //logger_.log(logLevel::DEBUG, "[Func: handleRequest] WAL: Locks Acquired.");
                                    }
                                }
                                send_accepted = true;
                            }
                        }
                        else if (accept_data.accept().phase() == ABORT_CROSS_SHARD) {
                            ld->cross_shard_consensus.stage= "ABORT";
                            ld->cross_shard_consensus.abort_consensus.accept_log.accept = make_shared<Accept>(accept_data.accept());
                            ld->abort_receiver = accept_data.abort_receiver();
                            ld->abort_sender = accept_data.abort_sender();
                            if (accept_data.is_committed()) {
                                if (!ld->cross_shard_consensus.abort_consensus.is_committed) {
                                    ld->cross_shard_consensus.abort_consensus.is_committed = true;
                                    ld->is_ready_to_release_locks = true;
                                    call_execute = true;
                                    if (ld->is_executed) {
                                        nodeOrig.performUndo(seqNum, request_digest);
                                    }
                                    if (ld->sender_side) nodeOrig.dbAccess_.unlock_datapoint(accept_data.accept().request().operation().transaction().sender(), ld->request_digest);
                                    else nodeOrig.dbAccess_.unlock_datapoint(accept_data.accept().request().operation().transaction().receiver(), ld->request_digest);
                                    ld->locks_released = true;
                                    if (nodeOrig.dbAccess_.delete_wal_log(seqNum, ld->request_digest)) {
                                        //logger_.log(logLevel::INFO, "[Func: SendAccepted] WAL : Deleting all logs as transaction is aborted.");
                                    }
                                    //logger_.log(logLevel::INFO, "[Func: SendNewView] Calling stopTnTimer().");
                                    nodeOrig.stopTnTimer();
                                }
                            }
                            else {
                                if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "START")) {
                                    //logger_.log(logLevel::DEBUG, "[Func: handleRequest] WAL: Transaction started.");
                                }
                                send_accepted = true;
                            }
                        }
                    }
                }

                if (call_execute) {
					bool expected = false;
					if (nodeOrig.isExecutionInProgress_.compare_exchange_strong(expected, true)) {
                        //logger_.log(logLevel::DEBUG, "[Func: SendNewView] Execution thread started.");
						nodeOrig.executeThreadpool_.enqueue([this, sequence_number = seqNum]() {
							this->nodeOrig.executeSequence(sequence_number);
						});
					}
                }
            
                if (send_accepted) {
                    shared_lock lk(nodeOrig.leaderIdMx_);
                    auto* call = new MainNode::AsyncNodeCall;
                    nodeOrig.sendAccepted(accepted, nodeOrig.leaderId_);
                }
            }
            
            int old_val = nodeOrig.sequenceNumber_.load();
            while (true) {
                int desired = max(old_val, max_seq_num);
                if (nodeOrig.sequenceNumber_.compare_exchange_weak(old_val, desired)) {
                    //logger_.log(logLevel::DEBUG, "[Func: SendNewView] STATE - sequenceNumber_ updated to " + to_string(desired));
                    break;
                }
            }

            if (nodeOrig.sequenceNumber_.load()==nodeOrig.lastExecutedSeqNum_.load()) {
                //logger_.log(logLevel::INFO, "[Func: SendNewView] Calling stopTnTimer().");
                nodeOrig.stopTnTimer();
            }
            else {
                //logger_.log(logLevel::INFO, "[Func: SendNewView] Calling startTnTimer().");
                nodeOrig.startTnTimer();
            }

            return grpc::Status::OK;

        }

        grpc::Status SendCatchUpRequest(grpc::ServerContext *context,
                                            const CatchUpRequest *catchup_request,
                                            Empty *response) override
        {
            //logger_.log(logLevel::MSG_IN, "[RPC: SendCatchUpRequest] - " + catchup_request->DebugString());
            if (!nodeOrig.nodeStatus_.load()) 
            {
                //logger_.log(logLevel::WARN, "[Func: SendCatchUpRequest] BRANCH: nodeStatus_ -> false (server inactive)");
                //logger_.log(logLevel::INFO, "[Func: SendCatchUpRequest] EXIT - Returning CANCELLED due to inactive node.");
                return grpc::Status::CANCELLED;
            }

            CatchUpResponse catchup_response;
            catchup_response.set_catchup_id(catchup_request->catchup_id());
            catchup_response.set_node(nodeOrig.id_);
            auto* accept_log_map = catchup_response.mutable_accept_log();

            for (const auto& seqNum : catchup_request->sequence_numbers()) {
                shared_ptr<LogData> ld= nullptr;
                AcceptData accept_data;
                //logger_.log(logLevel::MSG_IN, "[Func: SendCatchUpRequest] - seqNUm - "+ to_string(seqNum) + "| Trying to acquire lock for sequenceLogMx_.");
                {
                    lock_guard<mutex> lk(nodeOrig.sequenceLogMx_);
                    //logger_.log(logLevel::MSG_IN, "[Func: SendCatchUpRequest] - seqNUm - "+ to_string(seqNum) + "| Acquired lock for sequenceLogMx_.");
                    auto it = nodeOrig.sequenceLog_.find(seqNum);
                    if (it == nodeOrig.sequenceLog_.end()) continue;
                    else ld = it->second;
                }
                //logger_.log(logLevel::MSG_IN, "[Func: SendCatchUpRequest] - seqNUm - "+ to_string(seqNum) + "| Released lock for sequenceLogMx_.");
                {
                    lock_guard<mutex> lk(ld->mtx);
                    if (ld->is_intra_shard) {
                        if (ld->intra_shard_consensus.accept_log.accept==nullptr) continue;
                        accept_data.mutable_accept()->CopyFrom(*ld->intra_shard_consensus.accept_log.accept);
                        accept_data.set_is_committed(ld->intra_shard_consensus.is_committed);
                        accept_data.set_abort_sender(ld->abort_sender);
                        accept_data.set_abort_receiver(ld->abort_receiver);
                    }
                    else {
                        if (ld->cross_shard_consensus.stage=="PREPARE") {
                            if (ld->cross_shard_consensus.prepare_consensus.accept_log.accept==nullptr) continue;
                            accept_data.mutable_accept()->CopyFrom(*ld->cross_shard_consensus.prepare_consensus.accept_log.accept);
                            accept_data.set_is_committed(ld->cross_shard_consensus.prepare_consensus.is_committed);
                            accept_data.set_abort_sender(ld->abort_sender);
                            accept_data.set_abort_receiver(ld->abort_receiver);
                        }
                        else if (ld->cross_shard_consensus.stage=="COMMIT") {
                            if (ld->cross_shard_consensus.commit_consensus.accept_log.accept==nullptr) {
                                if (ld->cross_shard_consensus.prepare_consensus.accept_log.accept==nullptr) continue;
                                accept_data.mutable_accept()->CopyFrom(*ld->cross_shard_consensus.prepare_consensus.accept_log.accept);
                                accept_data.set_is_committed(ld->cross_shard_consensus.prepare_consensus.is_committed);
                                accept_data.set_abort_sender(ld->abort_sender);
                                accept_data.set_abort_receiver(ld->abort_receiver);
                            }
                            else {
                                accept_data.mutable_accept()->CopyFrom(*ld->cross_shard_consensus.commit_consensus.accept_log.accept);
                                accept_data.set_is_committed(ld->cross_shard_consensus.commit_consensus.is_committed);
                                accept_data.set_abort_sender(ld->abort_sender);
                                accept_data.set_abort_receiver(ld->abort_receiver);
                            }
                        }
                        else if (ld->cross_shard_consensus.stage=="ABORT") {
                            if (ld->cross_shard_consensus.abort_consensus.accept_log.accept==nullptr) {
                                if (ld->cross_shard_consensus.prepare_consensus.accept_log.accept==nullptr) continue;
                                accept_data.mutable_accept()->CopyFrom(*ld->cross_shard_consensus.prepare_consensus.accept_log.accept);
                                accept_data.set_is_committed(ld->cross_shard_consensus.prepare_consensus.is_committed);
                                accept_data.set_abort_sender(ld->abort_sender);
                                accept_data.set_abort_receiver(ld->abort_receiver);
                            }
                            else {
                                accept_data.mutable_accept()->CopyFrom(*ld->cross_shard_consensus.abort_consensus.accept_log.accept);
                                accept_data.set_is_committed(ld->cross_shard_consensus.abort_consensus.is_committed);
                                accept_data.set_abort_sender(ld->abort_sender);
                                accept_data.set_abort_receiver(ld->abort_receiver);
                            }
                        }
                        else continue;
                    }
                }
                (*accept_log_map)[seqNum] = accept_data; 
            }

            //logger_.log(logLevel::INFO, "[Func: SendCatchUpRequest] Sending CatchUpResponse message: "+catchup_response.DebugString());
            auto* call = new MainNode::AsyncNodeCall;
            call->response_reader = nodeOrig.nodes_[catchup_request->node()].nodeStub->AsyncSendCatchUpResponse(&call->context, catchup_response, &nodeOrig.cq_);
            call->response_reader->Finish(&call->reply, &call->status, (void*)call);

            return grpc::Status::OK;
        }

        grpc::Status SendCatchUpResponse(grpc::ServerContext *context,
                                            const CatchUpResponse *catchup_response,
                                            Empty *response) override
        {
            //logger_.log(logLevel::MSG_IN, "[RPC: SendCatchUpResponse] - " + catchup_response->DebugString());
            if (!nodeOrig.nodeStatus_.load()) 
            {
                //logger_.log(logLevel::WARN, "[Func: SendCatchUpResponse] BRANCH: nodeStatus_ -> false (server inactive)");
                //logger_.log(logLevel::INFO, "[Func: SendCatchUpResponse] EXIT - Returning CANCELLED due to inactive node.");
                return grpc::Status::CANCELLED;
            }

            shared_ptr<MainNode::CatchUpData> catchup_data;
            {
                lock_guard<mutex> lk(nodeOrig.catchUpRequestsMx_);
                catchup_data = nodeOrig.catchUpRequests_[catchup_response->catchup_id()];
            }
            {
                lock_guard<mutex> lk(catchup_data->mtx);
                if (catchup_data->receivedData) {
                    //logger_.log(logLevel::INFO, "[Func: SendCatchUpResponse] BRANCH: receivedData -> true (already processed catchup)");
                    return grpc::Status::OK;
                }
                catchup_data->receivedData = true;
            }
            int max_seq_num = nodeOrig.sequenceNumber_.load();
            for (const auto& it : catchup_response->accept_log()) {
                auto seqNum = it.first;
                auto accept_data = it.second;
                bool call_execute = false;
                max_seq_num = max(seqNum, max_seq_num);
                string request_digest = nodeOrig.serializeDeterministic(accept_data.accept().request());
                Accepted accepted;
                accepted.set_node(nodeOrig.id_);
                accepted.mutable_ballot_number()->CopyFrom(accept_data.accept().ballot_number());
                accepted.set_sequence_number(seqNum);
                accepted.set_phase(accept_data.accept().phase());
                accepted.set_is_no_op(accept_data.accept().is_no_op());
                accepted.mutable_request()->CopyFrom(accept_data.accept().request());
                bool send_accepted = false;
                shared_ptr<MainNode::LogData> ld = nullptr;
                //logger_.log(logLevel::MSG_IN, "[Func: SendCatchUpResponse] - seqNUm - "+ to_string(seqNum) + "| Trying to acquire lock for sequenceLogMx_.");
                {
                    lock_guard<mutex> lk1(nodeOrig.sequenceLogMx_);
                    //logger_.log(logLevel::MSG_IN, "[Func: SendCatchUpResponse] - seqNUm - "+ to_string(seqNum) + "| Acquired lock for sequenceLogMx_.");
                    auto log_it = nodeOrig.sequenceLog_.find(seqNum);
                    if (log_it!=nodeOrig.sequenceLog_.end()) {
                        ld = log_it->second;
                    }
                    else {
                        ld = make_shared<MainNode::LogData>();
                        nodeOrig.sequenceLog_[seqNum] = ld;
                    }
                }
                //logger_.log(logLevel::MSG_IN, "[Func: SendCatchUpResponse] - seqNUm - "+ to_string(seqNum) + "| Released lock for sequenceLogMx_.");
                {
                    lock_guard<mutex> lk1(ld->mtx);
                    if (accept_data.accept().phase() == INTRA_SHARD) {
                        if (!ld->is_intra_shard || ld->request_digest != request_digest
                        || ld->is_no_op!=accept_data.accept().is_no_op()) {
                            if (accept_data.accept().is_no_op()) {
                                ld->is_no_op = true;
                                ld->request = nullptr;
                                ld->request_digest.clear();
                            }
                            else {
                                ld->is_no_op = false;
                                ld->request = make_shared<Request>(accept_data.accept().request());
                                ld->request_digest = request_digest;
                                {
                                    lock_guard<mutex> lk2(nodeOrig.acceptedRequestsMx_);
                                    nodeOrig.acceptedRequests_.insert(ld->request_digest);
                                }
                            }
                            ld->is_intra_shard = true;
                            ld->sender_side = false;
                            ld->abort_receiver = false;
                            ld->abort_sender = false;
                        }

                        ld->ballot_number = Ballot(accept_data.accept().ballot_number().term_number(), accept_data.accept().ballot_number().process_id());
                        if (accept_data.is_committed()) {
                            if (!ld->intra_shard_consensus.is_committed) {
                                ld->intra_shard_consensus.is_committed = true;
                                ld->is_ready_to_execute = true;
                                ld->is_ready_to_release_locks = true;
                                call_execute = true;
                            }
                        }
                        else {
                            if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "START")) {
                                //logger_.log(logLevel::DEBUG, "[Func: SendCatchUpResponse] WAL: Transaction started.");
                            }
                            if (!ld->is_no_op) {
                                nodeOrig.dbAccess_.lock_datapoint(ld->request->operation().transaction().sender(), ld->request->operation().transaction().receiver(), request_digest);
                                if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", accept_data.accept().request().operation().transaction().sender()) &&
                                    nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", accept_data.accept().request().operation().transaction().receiver())) {
                                    //logger_.log(logLevel::DEBUG, "[Func: SendCatchUpResponse] WAL: Locks Acquired.");
                                }
                            }
                            send_accepted = true;
                        }
                        ld->intra_shard_consensus.accept_log.accept = make_shared<Accept>(accept_data.accept());
                    }
                    else {
                        {
                            lock_guard<mutex> lk (nodeOrig.crossShardRequestToSeqNumMx_);
                            nodeOrig.crossShardRequestToSeqNum_[request_digest] = seqNum;
                        }
                        if (ld->is_intra_shard || ld->request_digest != request_digest
                        || ld->is_no_op!=accept_data.accept().is_no_op()) {
                            ld->is_no_op = false;
                            ld->request = make_shared<Request>(accept_data.accept().request());
                            ld->request_digest = request_digest;
                            if (accept_data.accept().phase() != ABORT_CROSS_SHARD) {
                                lock_guard<mutex> lk2(nodeOrig.acceptedRequestsMx_);
                                nodeOrig.acceptedRequests_.insert(ld->request_digest);
                            }
                            ld->is_intra_shard = false;
                            if (nodeOrig.datapointToClusterMapping_[accept_data.accept().request().operation().transaction().sender()]==nodeOrig.clusterId_)
                                ld->sender_side = true;
                            else ld->sender_side = false;
                            ld->abort_receiver = false;
                            ld->abort_sender = false;
                        }
                        
                        ld->ballot_number = Ballot(accept_data.accept().ballot_number().term_number(), accept_data.accept().ballot_number().process_id());
                        
                        if (accept_data.accept().phase() == PREPARE_CROSS_SHARD) {
                            ld->cross_shard_consensus.stage= "PREPARE";
                            ld->cross_shard_consensus.prepare_consensus.accept_log.accept = make_shared<Accept>(accept_data.accept());
                            if (accept_data.is_committed()) {
                                if (!ld->cross_shard_consensus.prepare_consensus.is_committed) {
                                    ld->cross_shard_consensus.prepare_consensus.is_committed = true;
                                    ld->is_ready_to_execute = true;
                                    ld->is_ready_to_release_locks = false;
                                    call_execute = true;
                                }
                            }
                            else {
                                if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "START")) {
                                    //logger_.log(logLevel::DEBUG, "[Func: SendCatchUpResponse] WAL: Transaction started.");
                                }
                                if (ld->sender_side) {
                                    nodeOrig.dbAccess_.lock_datapoint(accept_data.accept().request().operation().transaction().sender(), -1, request_digest);
                                    if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", accept_data.accept().request().operation().transaction().sender())) {
                                        //logger_.log(logLevel::DEBUG, "[Func: SendCatchUpResponse] WAL: Locks Acquired.");
                                    }
                                }
                                else {
                                    nodeOrig.dbAccess_.lock_datapoint(accept_data.accept().request().operation().transaction().receiver(), -1, request_digest);
                                    if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", accept_data.accept().request().operation().transaction().receiver())) {
                                        //logger_.log(logLevel::DEBUG, "[Func: SendCatchUpResponse] WAL: Locks Acquired.");
                                    }
                                }
                                send_accepted = true;
                            }
                        }
                        else if (accept_data.accept().phase() == COMMIT_CROSS_SHARD) {
                            ld->cross_shard_consensus.stage= "COMMIT";
                            ld->cross_shard_consensus.commit_consensus.accept_log.accept = make_shared<Accept>(accept_data.accept());
                            if (accept_data.is_committed()) {
                                if (!ld->cross_shard_consensus.commit_consensus.is_committed) {
                                    ld->cross_shard_consensus.commit_consensus.is_committed = true;
                                    ld->is_ready_to_execute = true;
                                    ld->cross_shard_consensus.prepare_consensus.is_committed = true;
                                    ld->is_ready_to_release_locks = true;
                                    if (ld->is_executed) {
                                        if (ld->sender_side) nodeOrig.dbAccess_.unlock_datapoint(accept_data.accept().request().operation().transaction().sender(), ld->request_digest);
                                        else nodeOrig.dbAccess_.unlock_datapoint(accept_data.accept().request().operation().transaction().receiver(), ld->request_digest);
                                        ld->locks_released = true;
                                        if (nodeOrig.dbAccess_.delete_wal_log(seqNum, ld->request_digest)) {
                                            //logger_.log(logLevel::INFO, "[Func: SendCatchUpResponse] WAL : Deleting all logs as transaction is executed and committed.");
                                        }
                                        //logger_.log(logLevel::INFO, "[Func: SendCatchUpResponse] Calling stopTnTimer().");
                                        nodeOrig.stopTnTimer();
                                    }
                                    else call_execute = true;
                                }
                            }
                            else {
                                if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "START")) {
                                    //logger_.log(logLevel::DEBUG, "[Func: SendCatchUpResponse] WAL: Transaction started.");
                                }
                                if (ld->sender_side) {
                                    nodeOrig.dbAccess_.lock_datapoint(accept_data.accept().request().operation().transaction().sender(), -1, request_digest);
                                    if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", accept_data.accept().request().operation().transaction().sender())) {
                                        //logger_.log(logLevel::DEBUG, "[Func: SendCatchUpResponse] WAL: Locks Acquired.");
                                    }
                                }
                                else {
                                    nodeOrig.dbAccess_.lock_datapoint(accept_data.accept().request().operation().transaction().receiver(), -1, request_digest);
                                    if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", accept_data.accept().request().operation().transaction().receiver())) {
                                        //logger_.log(logLevel::DEBUG, "[Func: SendCatchUpResponse] WAL: Locks Acquired.");
                                    }
                                }
                                send_accepted = true;
                            }
                        }
                        else if (accept_data.accept().phase() == ABORT_CROSS_SHARD) {
                            ld->cross_shard_consensus.stage= "ABORT";
                            ld->cross_shard_consensus.abort_consensus.accept_log.accept = make_shared<Accept>(accept_data.accept());
                            ld->abort_receiver = accept_data.abort_receiver();
                            ld->abort_sender = accept_data.abort_sender();
                            if (accept_data.is_committed()) {
                                if (!ld->cross_shard_consensus.abort_consensus.is_committed) {
                                    ld->cross_shard_consensus.abort_consensus.is_committed = true;
                                    ld->is_ready_to_release_locks = true;
                                    call_execute = true;
                                    if (ld->is_executed) {
                                        nodeOrig.performUndo(seqNum, request_digest);
                                    }

                                    if (ld->sender_side) nodeOrig.dbAccess_.unlock_datapoint(accept_data.accept().request().operation().transaction().sender(), ld->request_digest);
                                    else nodeOrig.dbAccess_.unlock_datapoint(accept_data.accept().request().operation().transaction().receiver(), ld->request_digest);
                                    ld->locks_released = true;
                                    if (nodeOrig.dbAccess_.delete_wal_log(seqNum, ld->request_digest)) {
                                        //logger_.log(logLevel::INFO, "[Func: SendCatchUpResponse] WAL : Deleting all logs as transaction is aborted.");
                                    }
                                    //logger_.log(logLevel::INFO, "[Func: SendCatchUpResponse] Calling stopTnTimer().");
                                    nodeOrig.stopTnTimer();
                                }
                            }
                            else {
                                if (nodeOrig.dbAccess_.insert_wal_log(seqNum, request_digest, "START")) {
                                    //logger_.log(logLevel::DEBUG, "[Func: SendCatchUpResponse] WAL: Transaction started.");
                                }
                                send_accepted = true;
                            }
                        }
                    }
                }

                if (call_execute) {
					bool expected = false;
					if (nodeOrig.isExecutionInProgress_.compare_exchange_strong(expected, true)) {
                        //logger_.log(logLevel::DEBUG, "[Func: SendCatchUpResponse] Execution thread started.");
						nodeOrig.executeThreadpool_.enqueue([this, sequence_number = seqNum]() {
							this->nodeOrig.executeSequence(sequence_number);
						});
					}
                }
            
                if (send_accepted) {
                    string id = "n" + to_string(accept_data.accept().ballot_number().process_id());
                    nodeOrig.sendAccepted(accepted, id);
                }
            }
            
            int old_val = nodeOrig.sequenceNumber_.load();
            while (true) {
                int desired = max(old_val, max_seq_num);
                if (nodeOrig.sequenceNumber_.compare_exchange_weak(old_val, desired)) {
                    //logger_.log(logLevel::DEBUG, "[Func: SendCatchUpResponse] STATE - sequenceNumber_ updated to " + to_string(desired));
                    break;
                }
            }

            if (nodeOrig.sequenceNumber_.load()==nodeOrig.lastExecutedSeqNum_.load()) {
                //logger_.log(logLevel::INFO, "[Func: SendCatchUpResponse] Calling stopTnTimer().");
                nodeOrig.stopTnTimer();
            }
            else {
                //logger_.log(logLevel::INFO, "[Func: SendCatchUpResponse] Calling startTnTimer().");
                nodeOrig.startTnTimer();
            }

            return grpc::Status::OK;
        }

        grpc::Status SendCheckpoint(grpc::ServerContext *context,
                                            const Checkpoint *checkpoint,
                                            Empty *response) override 
        {
            //logger_.log(logLevel::MSG_IN, "[RPC: SendCheckpoint] Enter: - " + checkpoint->ShortDebugString());
            shared_ptr<MainNode::CheckpointData> checkpointEntry;
            int seqNum = checkpoint->last_checkpointed_sequence_number();
            {
                lock_guard<mutex> lk(nodeOrig.checkpointLogMx_);
                auto it = nodeOrig.checkpointLog_.find(seqNum);
                if (it != nodeOrig.checkpointLog_.end()) {
                    checkpointEntry = it->second;
                }
                else {
                    checkpointEntry = make_shared<MainNode::CheckpointData>();
                    checkpointEntry->sequence_number = seqNum;
                    nodeOrig.checkpointLog_[seqNum] = checkpointEntry;
                }
            }
            {
                lock_guard<mutex> l(checkpointEntry->mtx);
                auto it = checkpointEntry->nodes_received.find(checkpoint->node());
                if (it != checkpointEntry->nodes_received.end()) {
                    //logger_.log(logLevel::INFO, "[Func: SendCheckpoint] EXIT - Returning CANCELLED since Checkpoint from node " + checkpoint->node() + " is already processed.");
                    return grpc::Status::CANCELLED;
                }
                //logger_.log(logLevel::DEBUG, "[Func: SendCheckpoint] STATE - Checkpoint digest=" + checkpoint->data_digest());
                checkpointEntry->valid_checkpoint_count++;
                checkpointEntry->valid_checkpoints_received.push_back(make_shared<Checkpoint>(*checkpoint));
                checkpointEntry->nodes_received.insert(checkpoint->node());
            }

            return grpc::Status::OK;
        }

        private:
            Logger &logger_;
            MainNode &nodeOrig;
    };

    string id_, clusterId_, leaderId_, dbFile_;
    int port_, processId_;
    Logger logger_;
    DBAccessor dbAccess_;
    Ballot ballotNumber_;
    Ballot highestPromisedBallotNumber_;
    OrchestratorServiceImpl orchestratorService_{logger_, *this};
    NodeServiceImpl nodeService_{logger_, *this};
    ThreadPool threadPool_{12};
    ThreadPool executeThreadpool_{6};
    unique_ptr<grpc::Server> server_;
    thread nodeThread_;
    ResettableTimer tpTimer_, tnTimer_;
    unordered_map<string, Node> nodes_;
    unordered_map<string, Cluster> clusters_;
    Client client_;
    unordered_map<int, string> datapointToClusterMapping_;
    atomic<int> totalClusters_, clusterSize_, noOfFaultyNodes_, totalDatapoints_, sequenceNumber_{0},
        timeout2PCMs_, lastExecutedSeqNum_{0}, checkpointInterval_{100}, lastCheckpointedSequenceNumber_{0}, catchUpId_{0};
    atomic<bool> nodeStatus_{false}, iAmLeader_{false}, isLeaderKnown_{false}, isLeaderElectionInProgress_{false}, isExecutionInProgress_{false};
    deque<shared_ptr<Request>> pendingRequests_;
    unordered_map<string, shared_ptr<Reply>> clientTransactionsExecutionLog_;
    mutex clientTransactionsExecutionLogMx_, pendingRequestsMx_, prepareLogMx_, validPrepareMx_, acceptedRequestsMx_, sequenceLogMx_, crossShardRequestToSeqNumMx_, executionInProgressMx_,
        tnTimerMx_, waitingForLockMx_, randomMx_, catchUpRequestsMx_, awaitingLockReleaseHeapMx_, checkpointLogMx_;
    shared_mutex leaderIdMx_, ballotNumberMx_, highestPromisedBallotNumberMx_;
    struct AsyncNodeCall {
        Empty reply;
        grpc::ClientContext context;
        grpc::Status status;
        unique_ptr<grpc::ClientAsyncResponseReader<Empty>> response_reader;
    };
    CompletionQueue cq_;
    thread cqThread_;
    struct PrepareData {
        Ballot ballot_number;
        vector<shared_ptr<Promise>> promises_received;
        unordered_set<string> nodes_received_from;
        int count_of_promises_received = 0;
        bool has_consensus = false;
        mutex mtx;
    };
    unordered_map<Ballot, shared_ptr<PrepareData>> prepareLog_;
    deque<shared_ptr<Prepare>> validPrepare_;
    unordered_set<string> acceptedRequests_;
    set<int> awaitingLockReleaseHeap_;
    atomic<int> nextCheckpointSequenceNumber_{lastCheckpointedSequenceNumber_.load() + checkpointInterval_.load()};

    struct AcceptLogData {
        shared_ptr<Accept> accept = nullptr;
        vector<shared_ptr<Accepted>> accepted_received;
        unordered_set<string> nodes_received_from;
        int count_of_accepted_received = 0;
        bool has_consensus = false;
    };

    struct CommitLogData {
        shared_ptr<Commit> commit = nullptr;
    };

    struct IntraShardConsensus {
        AcceptLogData accept_log;
        CommitLogData commit_log;
        bool is_committed = false;
    };

    struct CrossShardPrepareConsensus {
        shared_ptr<Prepare_2PC> prepare_2pc = nullptr;
        shared_ptr<Prepared_2PC> prepared_2pc = nullptr;
        AcceptLogData accept_log;
        CommitLogData commit_log;
        bool is_committed = false;
        ResettableTimer timer;
    };

    struct CrossShardCommitConsensus {
        shared_ptr<Commit_2PC> commit_2pc = nullptr;
        shared_ptr<Ack_2PC> ack_2pc = nullptr;
        AcceptLogData accept_log;
        CommitLogData commit_log;
        bool is_committed = false;
        ResettableTimer timer;
    };

    struct CrossShardAbortConsensus {
        shared_ptr<Abort_2PC> abort_2pc = nullptr;
        shared_ptr<Ack_2PC> ack_2pc = nullptr;
        AcceptLogData accept_log;
        CommitLogData commit_log;
        bool is_committed = false;
        ResettableTimer timer;
    };

    struct CrossShardConsensus {
        CrossShardPrepareConsensus prepare_consensus;
        CrossShardCommitConsensus commit_consensus;
        CrossShardAbortConsensus abort_consensus;
        string stage;
    };

    struct LogData {
        int sequence_number;
        Ballot ballot_number;
        shared_ptr<Request> request = nullptr;
        string request_digest;
        bool is_no_op = false;
        bool is_intra_shard = false;
        bool sender_side = false;
        IntraShardConsensus intra_shard_consensus;
        CrossShardConsensus cross_shard_consensus;
        bool is_ready_to_execute = false;
        bool is_executed = false;
        bool is_ready_to_release_locks = false;
        bool locks_released = false;
        bool abort_sender = false;
        bool abort_receiver = false;
        shared_ptr<Reply> reply = nullptr;
        mutex mtx;
    };
    
    unordered_map<int, shared_ptr<LogData>> sequenceLog_;
    unordered_map<string, int> crossShardRequestToSeqNum_;
    using WalRow = std::unordered_map<std::string, std::string>;
    using WalResult = std::vector<WalRow>;
    unordered_map<int, deque<shared_ptr<Request>>> waitingForLock_;
    random_device rd;
    mt19937 gen;
    atomic<int> timeoutMs_, tpTimeoutMs_;
    struct CatchUpData {
        int id;
        bool receivedData = false;
        mutex mtx;
    };

    unordered_map<int, shared_ptr<CatchUpData>> catchUpRequests_;
    unordered_set<int> touchedDatapoints_;
    vector<string> newViewMessageList_;

    struct CheckpointData {
        int sequence_number;
        shared_ptr<Checkpoint> local_checkpoint;
        int valid_checkpoint_count = 0;
        vector<shared_ptr<Checkpoint>> valid_checkpoints_received;
        unordered_set<string> nodes_received;
        mutex mtx;
    };
    unordered_map<int, shared_ptr<CheckpointData>> checkpointLog_;

    void getRecovered() {
        //logger_.log(logLevel::INFO, "[Func: getRecovered] ENTER - Starting recovery process.");
        dbAccess_.clear_all_locks();
        nodeStatus_.store(true);
        WalResult rows;
        bool ok = dbAccess_.retrieve_in_progress_seq_num(rows);
        vector<int> seqNums;
        if (ok) {
            for (auto& row : rows) {
                seqNums.push_back(stoi(row["sequence_number"]));
            }
        }
        if (!seqNums.empty()) {
            //logger_.log(logLevel::INFO, "[Func: getRecovered] Branch: seqNums not empty.");
            int id = catchUpId_.fetch_add(1) + 1;
            CatchUpRequest catchup_request;
            catchup_request.set_node(id_);
            catchup_request.set_catchup_id(id);
            for (const auto& seqNum: seqNums) {
                catchup_request.add_sequence_numbers(seqNum);
            }

            shared_ptr<CatchUpData> cd = make_shared<CatchUpData>();
            cd->id = id;
            {
                lock_guard<mutex> lk(catchUpRequestsMx_);
                catchUpRequests_[id] = cd;
            }

            broadcastCatchupRequests(catchup_request);
        }
    }

    void broadcastCatchupRequests(const CatchUpRequest& catchup_request)
    {
        //logger_.log(logLevel::INFO, "[Func: broadcastCatchupRequests] ENTER");
        //logger_.log(logLevel::INFO, "CatchUpRequest message : "+ catchup_request.DebugString());
        for (auto &node_id : clusters_[clusterId_].node_ids)
        {
            if (node_id == id_) continue;
            auto* call = new AsyncNodeCall;
            call->response_reader = nodes_[node_id].nodeStub->AsyncSendCatchUpRequest(&call->context, catchup_request, &cq_);
            call->response_reader->Finish(&call->reply, &call->status, (void*)call);
        }
        //logger_.log(logLevel::INFO, "[Func: broadcastCatchupRequests] EXIT - CatchUpRequest dispatched to all peers.");
    }

    int getRandomInt(int min, int max)
    {
        //logger_.log(logLevel::DEBUG, "[Func: getRandomInt] ENTER - range [" + to_string(min) + "," + to_string(max) + "]");
        lock_guard<mutex> lock(randomMx_);
        uniform_int_distribution<> distrib(min, max);
        int val = distrib(gen);
        //logger_.log(logLevel::DEBUG, "[Func: getRandomInt] EXIT - generated value: " + to_string(val));
        return val;
    }

    void consumeNodeSetupRequest(const NodeSetupRequest& req) {
        //logger_.log(logLevel::INFO, "[Func: consumeNodeSetupRequest] ENTER - Starting setting up the node configurations. ");
        nodes_.clear();
        clusters_.clear();

        totalClusters_.store(req.total_clusters());
        clusterSize_.store(req.cluster_size());
        noOfFaultyNodes_.store(req.faulty_nodes());
        totalDatapoints_.store(req.total_datapoints());

        for (const auto& nMsg : req.nodes()) {
            if (nMsg.id()==id_) continue;
            Node &node = nodes_[nMsg.id()];

            node.id = nMsg.id();
            node.host = nMsg.host();
            node.port = nMsg.port();
            node.cluster_id = nMsg.cluster_id();
            auto channel = grpc::CreateChannel(nMsg.host() + ":" + to_string(nMsg.port()), grpc::InsecureChannelCredentials());
            node.nodeStub = NodeService::NewStub(channel);
            for (int i = 0; i < 4; i++) {
                auto channel = grpc::CreateChannel(nMsg.host() + ":" + to_string(nMsg.port()), grpc::InsecureChannelCredentials());
                node.nodeStubs.push_back(NodeService::NewStub(channel));
            }
            node.acceptStreamRunning = true;
            node.acceptStreamThread = thread([this, nid = node.id]() {
                auto &nodeRef = nodes_.at(nid);
                auto &stub = *nodeRef.nodeStubs[0];

                while (true) {
                    grpc::ClientContext ctx;
                    Empty response;
                    
                    unique_ptr<grpc::ClientWriter<Accept>> writer =
                        stub.SendAcceptStream(&ctx, &response);

                    while (true) {
                        Accept req;

                        {
                            unique_lock<mutex> lk(nodeRef.acceptStreamQueueMx);

                            nodeRef.acceptStreamQueueCv.wait(lk, [&]{
                                return !nodeRef.acceptStreamQueue.empty() || !nodeRef.acceptStreamRunning;
                            });

                            
                            if (!nodeRef.acceptStreamRunning && nodeRef.acceptStreamQueue.empty()) {
                                writer->WritesDone();
                                writer->Finish();
                                return;
                            }

                            
                            req = move(nodeRef.acceptStreamQueue.front());
                            nodeRef.acceptStreamQueue.pop_front();
                        }

                        
                        if (!writer->Write(req)) {
                            logger_.log(logLevel::ERROR,
                                "[AcceptStreaming] Write failed on node " + nid + ". Recreating stream...");

                            writer->WritesDone();
                            grpc::Status oldStatus = writer->Finish();
                            // break inner loop -> outer loop will create a new stream
                            break;
                        }
                    }
                }
            });

            node.commitStreamRunning = true;
            node.commitStreamThread = thread([this, nid = node.id]() {
                auto &nodeRef = nodes_.at(nid);
                auto &stub = *nodeRef.nodeStubs[1]; 

                while (true) {
                    grpc::ClientContext ctx;
                    Empty response;
                    unique_ptr<grpc::ClientWriter<Commit>> writer =
                        stub.SendCommitStream(&ctx, &response);

                    while (true) {
                        Commit req;

                        {
                            unique_lock<mutex> lk(nodeRef.commitStreamQueueMx);

                            nodeRef.commitStreamQueueCv.wait(lk, [&]{
                                return !nodeRef.commitStreamQueue.empty() || !nodeRef.commitStreamRunning;
                            });

                            if (!nodeRef.commitStreamRunning && nodeRef.commitStreamQueue.empty()) {
                                writer->WritesDone();
                                writer->Finish();
                                return;
                            }

                            req = move(nodeRef.commitStreamQueue.front());
                            nodeRef.commitStreamQueue.pop_front();
                        }

                        if (!writer->Write(req)) {
                            logger_.log(logLevel::ERROR,
                                "[CommitStreaming] Write failed on node " + nid + ". Recreating stream...");

                            writer->WritesDone();
                            grpc::Status oldStatus = writer->Finish();
                            break;
                        }
                    }
                }
            });

            node.acceptedStreamRunning = true;
            node.acceptedStreamThread = thread([this, nid = node.id]() {
                auto &nodeRef = nodes_.at(nid);
                auto &stub = *nodeRef.nodeStubs[2];

                while (true) {
                    grpc::ClientContext ctx;
                    Empty response;

                    unique_ptr<grpc::ClientWriter<Accepted>> writer =
                        stub.SendAcceptedStream(&ctx, &response);

                    while (true) {
                        Accepted req;

                        {
                            unique_lock<mutex> lk(nodeRef.acceptedStreamQueueMx);

                            nodeRef.acceptedStreamQueueCv.wait(lk, [&]{
                                return !nodeRef.acceptedStreamQueue.empty() || !nodeRef.acceptedStreamRunning;
                            });

                            
                            if (!nodeRef.acceptedStreamRunning && nodeRef.acceptedStreamQueue.empty()) {
                                writer->WritesDone();
                                writer->Finish();
                                return;
                            }

                            req = move(nodeRef.acceptedStreamQueue.front());
                            nodeRef.acceptedStreamQueue.pop_front();
                        }

                        if (!writer->Write(req)) {
                            logger_.log(logLevel::ERROR,
                                "[AcceptedStreaming] Write failed on node " + nid + ". Recreating stream...");

                            writer->WritesDone();
                            grpc::Status oldStatus = writer->Finish();
                            break;
                        }
                    }
                }
            });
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
            if (cMsg.cluster_id() == clusterId_) {
                timeoutMs_.store(getRandomInt(cMsg.tntimeoutms()-50, cMsg.tntimeoutms()+50));
                tpTimeoutMs_.store(getRandomInt(cMsg.tptimeoutms()-50, cMsg.tptimeoutms()+50));
                timeout2PCMs_.store(cMsg.pctimeoutms());
            }
        }

        auto channel = grpc::CreateChannel(req.client().host() + ":" + to_string(req.client().port()), grpc::InsecureChannelCredentials());
        unique_ptr<NodeService::Stub> stub(NodeService::NewStub(channel));
        client_ = {req.client().id(), req.client().host(), req.client().port(), move(stub)};

        nodeStatus_.store(req.activate_node());
        //logger_.log(logLevel::INFO, "[Func: consumeNodeSetupRequest] STATE - Server Live Status Changed to " + to_string(nodeStatus_.load()));
        // verifyClusters();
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
                cout << "Node Stub: " << (node.nodeStub ? "Initialized" : "Not Initialized") << endl;
                cout << "-----------------------------" << endl;
            }

            cout << "=============================" << endl;
        }

        cout << "Datapoints mapping: " << endl;
        for (const auto& mapping : datapointToClusterMapping_) {
            cout << "Key: " << mapping.first << " Cluster: " << mapping.second << endl;
        }
    }

    void runServer()
    {
        //logger_.log(logLevel::INFO, "[Func: runServer] ENTER - Starting gRPC server on port " + to_string(port_));
        string server_address("0.0.0.0:" + to_string(port_));
        grpc::ServerBuilder builder;
        builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
        builder.RegisterService(&orchestratorService_);
        builder.RegisterService(&nodeService_);
        server_ = builder.BuildAndStart();
        cout << "Server listening on " << server_address << endl;
        nodeThread_ = thread([this]()
                             { server_->Wait(); });
        sleep_for(seconds(5));
        //logger_.log(logLevel::INFO, "[Func: runServer] EXIT - Server started at " + server_address);
    }

    void stopServer() {
        //logger_.log(logLevel::INFO, "[Func: ~MainNode] ENTER - Shutting down node and cleaning up resources.");
        for (auto &kv : nodes_) {
            Node &node = kv.second;
            {
                std::lock_guard<std::mutex> lk(node.acceptStreamQueueMx);
                node.acceptStreamRunning = false;
            }
            node.acceptStreamQueueCv.notify_all();
            if (node.acceptStreamThread.joinable())
                node.acceptStreamThread.join();

            {
                std::lock_guard<std::mutex> lk(node.commitStreamQueueMx);
                node.commitStreamRunning = false;
            }
            node.commitStreamQueueCv.notify_all();
            if (node.commitStreamThread.joinable())
                node.commitStreamThread.join();
            
            {
                std::lock_guard<std::mutex> lk(node.acceptedStreamQueueMx);
                node.acceptedStreamRunning = false;
            }
            node.acceptedStreamQueueCv.notify_all();
            if (node.acceptedStreamThread.joinable())
                node.acceptedStreamThread.join();
        }
        cq_.Shutdown();
        //logger_.log(logLevel::DEBUG, "[Func: ~MainNode] ACTION - Completion queue shutdown initiated.");
        if (cqThread_.joinable()) cqThread_.join();
        if (server_) 
        {
            server_->Shutdown();
            //logger_.log(logLevel::DEBUG, "[Func: ~MainNode] ACTION - Server shutdown completed.");
        }
        if (nodeThread_.joinable()) nodeThread_.join();
        //logger_.log(logLevel::INFO, "[Func: ~MainNode] EXIT - Cleanup completed successfully.");
    }

    json openJsonFile(const string &file_path)
    {
        //logger_.log(logLevel::DEBUG, "[Func: openJsonFile] ENTER - path=" + file_path);
        ifstream f(file_path);
        json j;
        if (!f.is_open())
        {
            //logger_.log(logLevel::WARN, "[Func: openJsonFile] WARN - Could not open file: " + file_path);
            return j;
        }
        f >> j;
        //logger_.log(logLevel::DEBUG, "[Func: openJsonFile] EXIT - loaded keys=" + to_string(j.size()));
        return j;
    }

    bool writeJsonFile(const string& fileName, json& dataJson)
    {
        //logger_.log(logLevel::DEBUG, "[Func: writeJsonFile] ENTER - path=" + fileName + ", bytes=" + to_string(dataJson.dump().size()));
        ofstream outFile(fileName);
        if (!outFile.is_open())
        {
            //logger_.log(logLevel::ERROR, "[Func: writeJsonFile] ERROR - could not open file for writing: " + fileName);
            return false;
        }

        outFile << dataJson.dump();
        outFile.close();
        //logger_.log(logLevel::DEBUG, "[Func: writeJsonFile] EXIT - write success");
        return true;
    }

    string serializeDeterministic(const google::protobuf::Message& msg) {
        string out;
        google::protobuf::io::StringOutputStream stringStream(&out);
        google::protobuf::io::CodedOutputStream codedStream(&stringStream);
        codedStream.SetSerializationDeterministic(true);
        msg.SerializeToCodedStream(&codedStream);
        return out;
    }

    void sendReplyToClient(const Reply &reply)
    {
        //logger_.log(logLevel::INFO, "[Func: sendReplyToClient] ENTER - Sending reply to client " + client_.id);
        // {
        //     lock_guard<mutex> l(logMx_);
        //     log_.push_back(//logger_.log(logLevel::MSG_OUT, "[RPC: sendReplyToClient] - "+reply.DebugString()));
        // }
        auto* call = new AsyncNodeCall;
        call->response_reader = client_.nodeStub->AsyncSendReply(&call->context, reply, &cq_);
        call->response_reader->Finish(&call->reply, &call->status, (void*)call);
        //logger_.log(logLevel::DEBUG, "[Func: sendReplyToClient] ACTION - Async reply send initiated for client " + client_.id);
        //logger_.log(logLevel::INFO, "[Func: sendReplyToClient] EXIT - Reply dispatched to client " + client_.id);
    }

    void ProcessCompletions() {
        //logger_.log(logLevel::INFO, "[Func: ProcessCompletions] ENTER - Starting to process gRPC completions.");
        void* tag;
        bool ok;
        while (cq_.Next(&tag, &ok)) {
            auto* call = static_cast<AsyncNodeCall*>(tag);
            delete call;
            //logger_.log(logLevel::DEBUG, "[Func: ProcessCompletions] ACTION - Completed async call cleanup.");
        }
        //logger_.log(logLevel::INFO, "[Func: ProcessCompletions] EXIT - All completions processed.");
    }

    void leaderElection() {
        logger_.log(logLevel::INFO, "[Func: leaderElection] ENTER - Starting leader election process.");
        if (!nodeStatus_.load()) {
            //logger_.log(logLevel::INFO, "[Func: leaderElection] Branch: nodeStatus_ = false.");
            isLeaderElectionInProgress_.store(false);
            return;
        }
        int waitFor = -1;
        while (true) {
            if (tpTimer_.is_running()) {
                waitFor = 100;
                //logger_.log(logLevel::DEBUG, "[Func: leaderElection] Timer running -> waiting for remaining " + to_string(waitFor) + " ms.");
            } else break;
            if (waitFor != -1) {
                //logger_.log(logLevel::DEBUG, "[Func: leaderElection] Sleeping for wait duration.");
                sleep_for(milliseconds(waitFor));
            }
        }

        if (iAmLeader_.load()) {
            //logger_.log(logLevel::INFO, "[Func: leaderElection] BRANCH: Already leader -> processing pending requests.");

            {
                lock_guard<mutex> lk(pendingRequestsMx_);
                //logger_.log(logLevel::DEBUG, "[Func: leaderElection] Pending requests count = " + to_string(pendingRequests_.size()));

                while (!pendingRequests_.empty()) {
                    auto request = pendingRequests_.front();

                    //logger_.log(logLevel::DEBUG, "[Func: leaderElection] Enqueueing pending request to thread pool.");
                    threadPool_.enqueue([this, requestCopy = request]() {
                        this->handleRequest(*requestCopy);
                    });

                    pendingRequests_.pop_front();
                }
            }

            isLeaderElectionInProgress_.store(false);
            //logger_.log(logLevel::INFO, "[Func: leaderElection] EXIT - Leader election done (already leader).");
            return;
        }

        if (isLeaderKnown_.load()) {
            //logger_.log(logLevel::INFO, "[Func: leaderElection] BRANCH: Leader known -> forwarding pending requests to leader.");

            {
                lock_guard<mutex> lk(pendingRequestsMx_);
                //logger_.log(logLevel::DEBUG, "[Func: leaderElection] Pending requests count = " + to_string(pendingRequests_.size()));

                while (!pendingRequests_.empty()) {
                    auto request = pendingRequests_.front();
                    //logger_.log(logLevel::DEBUG, "[Func: leaderElection] Forwarding pending request to leader.");
                    pendingRequests_.pop_front();
                }
            }

            isLeaderElectionInProgress_.store(false);
            //logger_.log(logLevel::INFO, "[Func: leaderElection] EXIT - Leader election done (leader known).");
            return;
        }

        //logger_.log(logLevel::INFO, "[Func: leaderElection] BRANCH: Leader unknown -> initiating Prepare phase.");

        Prepare prepare;
        prepare.set_node(id_);

        IntPair* ballot_number = prepare.mutable_ballot_number();
        shared_ptr<PrepareData> prepare_data = make_shared<PrepareData>();

        {
            unique_lock lk(ballotNumberMx_);
            //logger_.log(logLevel::DEBUG, "[Func: leaderElection] Bumping term number for new ballot.");
            
            ballotNumber_.bump_term();

            ballot_number->set_term_number(ballotNumber_.term_no());
            ballot_number->set_process_id(ballotNumber_.process_id());

            prepare_data->ballot_number = ballotNumber_;

            //logger_.log(logLevel::INFO, "[Func: leaderElection] New ballot: term=" + to_string(ballotNumber_.term_no()) + ", process_id=" + to_string(ballotNumber_.process_id()));
        }

        {
            unique_lock lk(highestPromisedBallotNumberMx_);
            highestPromisedBallotNumber_ = ballotNumber_;
            //logger_.log(logLevel::DEBUG, "[Func: leaderElection] Updated highestPromisedBallotNumber.");
        }

        {
            lock_guard<mutex> lk(prepareLogMx_);
            prepareLog_[prepare_data->ballot_number] = prepare_data;
            //logger_.log(logLevel::DEBUG, "[Func: leaderElection] Inserted prepareData into prepareLog.");
        }

        logger_.log(logLevel::INFO, "[Func: leaderElection] Broadcasting Prepare message to all nodes : " + prepare.DebugString());
        broadcastPrepare(prepare);
        //logger_.log(logLevel::INFO, "[Func: leaderElection] Calling startTnTimer().");
        startTnTimer();

        //logger_.log(logLevel::INFO, "[Func: leaderElection] EXIT - Leader election initiated.");
    }

    void broadcastPrepare(const Prepare& prepare)
    {
        //logger_.log(logLevel::INFO, "[Func: broadcastPrepare] ENTER");
        for (auto &node_id : clusters_[clusterId_].node_ids)
        {
            if (node_id == id_) continue;
            auto* call = new AsyncNodeCall;
            call->response_reader = nodes_[node_id].nodeStub->AsyncSendPrepare(&call->context, prepare, &cq_);
            call->response_reader->Finish(&call->reply, &call->status, (void*)call);
        }
        //logger_.log(logLevel::INFO, "[Func: broadcastPrepare] EXIT - Prepare dispatched to all peers.");
    }

    void broadcastAccept(const Accept& accept)
    {
        //logger_.log(logLevel::INFO, "[Func: broadcastAccept] ENTER");
        logger_.log(logLevel::INFO, "Accept message : "+ accept.DebugString());
        for (auto &node_id : clusters_[clusterId_].node_ids)
        {
            if (node_id == id_) continue;
            // auto* call = new AsyncNodeCall;
            // call->response_reader = nodes_[node_id].nodeStub->AsyncSendAccept(&call->context, accept, &cq_);
            // call->response_reader->Finish(&call->reply, &call->status, (void*)call);
            auto &node = nodes_[node_id];
            {
                lock_guard<mutex> lk(node.acceptStreamQueueMx);
                node.acceptStreamQueue.push_back(accept);
            }
            node.acceptStreamQueueCv.notify_one();
        }
        //logger_.log(logLevel::INFO, "[Func: broadcastAccept] EXIT - Accept dispatched to all peers.");
    }

    void handleNodeTimerExpiry() {
        if (!nodeStatus_.load()) return;
        iAmLeader_.store(false);
        isLeaderKnown_.store(false);
        {
            unique_lock lk(leaderIdMx_);
            leaderId_.clear();
        }
        
        shared_ptr<Prepare> valid_prepare = nullptr;
        Ballot ballot_number;

        {
            lock_guard<mutex> lk(validPrepareMx_);
            while (!validPrepare_.empty()) {
                auto p = validPrepare_.front();
                Ballot b(p->ballot_number().term_number(), p->ballot_number().process_id());
                if (b>ballot_number) {
                    ballot_number = b;
                    valid_prepare = p;
                }
                validPrepare_.pop_front();
            }
        }
        {
            unique_lock lk(highestPromisedBallotNumberMx_);
            if (ballot_number>highestPromisedBallotNumber_) {
                highestPromisedBallotNumber_ = ballot_number;
            }
        }

        if (valid_prepare!=nullptr) {
            Promise promise = createPromiseMessage(ballot_number);
            auto* call = new AsyncNodeCall;
            call->response_reader = nodes_[valid_prepare->node()].nodeStub->AsyncSendPromise(&call->context, promise, &cq_);
            call->response_reader->Finish(&call->reply, &call->status, (void*)call);
            if (!tpTimer_.is_running()) {
                //logger_.log(logLevel::DEBUG, "[Func: handleNodeTimerExpiry] BRANCH: tpTimer_ not running -> starting timeout tpTimer_.");
                tpTimer_.start(milliseconds(tpTimeoutMs_.load()), [this]() {
                });
            }
            else {
                //logger_.log(logLevel::DEBUG, "[Func: handleNodeTimerExpiry] BRANCH: tpTimer_ running -> resetting timeout tpTimer_.");
                tpTimer_.reset(milliseconds(tpTimeoutMs_.load()));
            }
        }
        isLeaderElectionInProgress_.store(false);
        bool expected = false;
		if (isLeaderElectionInProgress_.compare_exchange_strong(expected, true)) {
			//logger_.log(logLevel::DEBUG, "[Func: handleNodeTimerExpiry] ACTION - Starting leader election.");
			threadPool_.enqueue([this]() {
				this->leaderElection();
			});
		}
    }

    void handleRequest(const Request& request) {
        //logger_.log(logLevel::INFO, "[handleRequest] ENTER request_digest=" + serializeDeterministic(request));
        if (!nodeStatus_.load()) {
            //logger_.log(logLevel::INFO, "[handleRequest] Branch: nodeStatus_ = false.");
            return;
        }
        string request_digest = serializeDeterministic(request);

        {
            lock_guard<mutex> lg(acceptedRequestsMx_);
            auto it = acceptedRequests_.find(request_digest);
            if (it != acceptedRequests_.end()) {
                //logger_.log(logLevel::INFO, "[handleRequest] DUPLICATE request_digest=" + request_digest);
                return;
            }
            else {
                acceptedRequests_.insert(request_digest);
            }
        }

        if (request.operation().type() == READ_ONLY) {
            //logger_.log(logLevel::INFO, "[handleRequest] TYPE=READ_ONLY sender=" + to_string(request.operation().transaction().sender()));
            int sender = request.operation().transaction().sender();
            if (dbAccess_.lock_datapoint(sender, -1, request_digest)) {
                //logger_.log(logLevel::INFO, "[handleRequest] READ_ONLY lock_acquired sender=" + to_string(sender));
                int balance = dbAccess_.read_datapoint(sender);
                //logger_.log(logLevel::INFO, "[handleRequest] READ_ONLY read_datapoint sender=" + to_string(sender) + " balance=" + to_string(balance));
                dbAccess_.unlock_datapoint(sender, request_digest);
                //logger_.log(logLevel::INFO, "[handleRequest] Calling stopTnTimer()");
                stopTnTimer();
                if (balance == -1) {
                    //logger_.log(logLevel::INFO, "[handleRequest] READ_ONLY balance_not_found sender=" + to_string(sender));
                    return;
                }
                
                Reply reply;
                if (iAmLeader_.load()) reply.set_node(id_);
                else {
                    shared_lock lk(leaderIdMx_);
                    reply.set_node(leaderId_);
                }
                reply.set_timestamp(request.timestamp());
                reply.set_successfully_processed(true);
                reply.set_balance_value(balance);
                reply.mutable_operation()->CopyFrom(request.operation());
                IntPair* bn = reply.mutable_ballot_number();
                {
                    shared_lock lk(ballotNumberMx_);
                    bn->set_term_number(ballotNumber_.term_no());
                    bn->set_process_id(ballotNumber_.process_id());
                }
                {
                    lock_guard<mutex> lk(clientTransactionsExecutionLogMx_);
                    clientTransactionsExecutionLog_[request_digest] = make_shared<Reply>(reply);
                }
                //logger_.log(logLevel::INFO, "[handleRequest] READ_ONLY sending_reply digest=" + request_digest);
                sendReplyToClient(reply);
                return;
            }
            else {
                //logger_.log(logLevel::INFO, "[handleRequest] READ_ONLY lock_failed sender=" + to_string(sender));
                {
                    lock_guard<mutex> lg(acceptedRequestsMx_);
                    acceptedRequests_.erase(request_digest);
                }
                {
                    lock_guard<mutex> lock(waitingForLockMx_);
                    waitingForLock_[sender].push_back(make_shared<Request>(request));
                }
                return;
            }
        }
        else if (request.operation().type() == READ_WRITE) {
            //logger_.log(logLevel::INFO, "[handleRequest] TYPE=READ_WRITE sender=" + to_string(request.operation().transaction().sender()) + " receiver=" + to_string(request.operation().transaction().receiver()));
            int sender = request.operation().transaction().sender();
            int receiver = request.operation().transaction().receiver();
            int unit = request.operation().transaction().unit();
            int seqNum;            

            if (datapointToClusterMapping_[sender] == clusterId_ && datapointToClusterMapping_[receiver] == clusterId_) {
                //logger_.log(logLevel::INFO, "[handleRequest] INTRA_SHARD sender=" + to_string(sender) + " receiver=" + to_string(receiver));
                if (dbAccess_.lock_datapoint(sender, receiver, request_digest)) {
                    //logger_.log(logLevel::INFO, "[handleRequest] INTRA_SHARD lock_success sender=" + to_string(sender) + " receiver=" + to_string(receiver));
                    {
                        lock_guard<mutex> lk(acceptedRequestsMx_);
                        acceptedRequests_.insert(request_digest);
                    }
                    
                    seqNum = sequenceNumber_.fetch_add(1) + 1;
                    //logger_.log(logLevel::INFO, "[handleRequest] INTRA_SHARD seqNum=" + to_string(seqNum));

                    dbAccess_.insert_wal_log(seqNum, request_digest, "START");
                    dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", sender);
                    dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", receiver);

                    shared_ptr<LogData> ld = make_shared<LogData>();
                    {
                        shared_lock lk(ballotNumberMx_);
                        ld->ballot_number = ballotNumber_;
                    }
                    //logger_.log(logLevel::DEBUG, "[handleRequest] seqNum=" + to_string(seqNum) + " || Print Request Message before adding it in ld : "+request.DebugString());
                    ld->is_intra_shard = true;
                    ld->request = make_shared<Request>(request);
                    ld->request_digest = request_digest;
                    ld->sequence_number = seqNum;
                    //logger_.log(logLevel::DEBUG, "[handleRequest] seqNum=" + to_string(seqNum) + " || Print Request Message just after adding it in ld : "+request.DebugString());
                    Accept accept;
                    accept.set_sequence_number(seqNum);
                    accept.set_phase(INTRA_SHARD);
                    accept.set_node(id_);
                    accept.mutable_request()->CopyFrom(request);
                    accept.mutable_ballot_number()->set_term_number(ld->ballot_number.term_no());
                    accept.mutable_ballot_number()->set_process_id(ld->ballot_number.process_id());
                    //logger_.log(logLevel::DEBUG, "[handleRequest] seqNum=" + to_string(seqNum) + " || Print Accept Message just after creation : "+accept.DebugString());
                    //logger_.log(logLevel::INFO, "[handleRequest] INTRA_SHARD AcceptBuilt seqNum=" + to_string(seqNum) + " phase=INTRA_SHARD");

                    ld->intra_shard_consensus.accept_log.accept = make_shared<Accept>(accept);
                    //logger_.log(logLevel::MSG_IN, "[RPC: handleRequest] - seqNUm - "+ to_string(seqNum) + "| Trying to acquire lock for sequenceLogMx_.");
                    {
                        lock_guard<mutex> lk(sequenceLogMx_);
                        //logger_.log(logLevel::MSG_IN, "[RPC: handleRequest] - seqNUm - "+ to_string(seqNum) + "| Acquired lock for sequenceLogMx_.");
                        sequenceLog_[seqNum] = ld;
                    }
                    //logger_.log(logLevel::MSG_IN, "[RPC: handleRequest] - seqNUm - "+ to_string(seqNum) + "| Released lock for sequenceLogMx_.");
                    {
                        lock_guard<mutex> lk(awaitingLockReleaseHeapMx_);
                        awaitingLockReleaseHeap_.insert(seqNum);
                    }
                    //logger_.log(logLevel::INFO, "[handleRequest] INTRA_SHARD broadcasting_accept seqNum=" + to_string(seqNum));
                    //logger_.log(logLevel::DEBUG, "[handleRequest] seqNum=" + to_string(seqNum) + " || Print Accept Message just before broadcast : "+accept.DebugString());
                    broadcastAccept(accept);
                }
                else {
                    //logger_.log(logLevel::INFO, "[handleRequest] INTRA_SHARD lock_failed sender=" + to_string(sender) + " receiver=" + to_string(receiver));
                    {
                        lock_guard<mutex> lg(acceptedRequestsMx_);
                        acceptedRequests_.erase(request_digest);
                    }
                    {
                        lock_guard<mutex> lock(waitingForLockMx_);
                        waitingForLock_[sender].push_back(make_shared<Request>(request));
                        waitingForLock_[receiver].push_back(make_shared<Request>(request));
                    }
                }
                return;
            }
            else if (datapointToClusterMapping_[sender] == clusterId_) {
                //logger_.log(logLevel::INFO, "[handleRequest] CROSS_SHARD_SENDER sender=" + to_string(sender) + " receiver=" + to_string(receiver));
                if (dbAccess_.read_datapoint(sender) < unit) {
                    //logger_.log(logLevel::INFO, "[handleRequest] CROSS_SHARD_SENDER insufficient_balance sender=" + to_string(sender));
                    return;
                }
                if (dbAccess_.lock_datapoint(sender, -1, request_digest)) {
                    //logger_.log(logLevel::INFO, "[handleRequest] CROSS_SHARD_SENDER lock_success sender=" + to_string(sender));

                    seqNum = sequenceNumber_.fetch_add(1) + 1;
                    //logger_.log(logLevel::INFO, "[handleRequest] CROSS_SHARD_SENDER seqNum=" + to_string(seqNum));

                    dbAccess_.insert_wal_log(seqNum, request_digest, "START");
                    dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", sender);

                    shared_ptr<LogData> ld = make_shared<LogData>();
                    {
                        shared_lock lk(ballotNumberMx_);
                        ld->ballot_number = ballotNumber_;
                    }
                    ld->is_intra_shard = false;
                    ld->sender_side = true;
                    ld->request = make_shared<Request>(request);
                    ld->request_digest = request_digest;
                    ld->sequence_number = seqNum;

                    Accept accept;
                    accept.set_sequence_number(seqNum);
                    accept.set_phase(PREPARE_CROSS_SHARD);
                    accept.set_node(id_);
                    accept.mutable_request()->CopyFrom(request);
                    accept.mutable_ballot_number()->set_term_number(ld->ballot_number.term_no());
                    accept.mutable_ballot_number()->set_process_id(ld->ballot_number.process_id());

                    //logger_.log(logLevel::INFO, "[handleRequest] CROSS_SHARD_SENDER AcceptBuilt seqNum=" + to_string(seqNum) + " phase=PREPARE");

                    ld->cross_shard_consensus.stage = "PREPARE";
                    ld->cross_shard_consensus.prepare_consensus.accept_log.accept = make_shared<Accept>(accept);
                
                    Prepare_2PC prepare_2pc;
                    prepare_2pc.set_node(id_);
                    prepare_2pc.set_timestamp(request.timestamp());
                    prepare_2pc.mutable_request()->CopyFrom(request);

                    ld->cross_shard_consensus.prepare_consensus.prepare_2pc = make_shared<Prepare_2PC>(prepare_2pc);
                    //logger_.log(logLevel::MSG_IN, "[RPC: handleRequest] - seqNUm - "+ to_string(seqNum) + "| Trying to acquire lock for sequenceLogMx_.");
                    {
                        lock_guard<mutex> lk(sequenceLogMx_);
                        //logger_.log(logLevel::MSG_IN, "[RPC: handleRequest] - seqNUm - "+ to_string(seqNum) + "| Acquired lock for sequenceLogMx_.");
                        sequenceLog_[seqNum] = ld;
                    }
                    //logger_.log(logLevel::MSG_IN, "[RPC: handleRequest] - seqNUm - "+ to_string(seqNum) + "| Released lock for sequenceLogMx_.");

                    //logger_.log(logLevel::INFO, "[handleRequest] CROSS_SHARD_SENDER sending Prepare_2PC seqNum=" + to_string(seqNum));
                    auto* call = new AsyncNodeCall;
                    call->response_reader = nodes_[clusters_[datapointToClusterMapping_[receiver]].leader_node_id].nodeStub->AsyncSendPrepare2PC(&call->context, prepare_2pc, &cq_);
                    call->response_reader->Finish(&call->reply, &call->status, (void*)call);

                    //logger_.log(logLevel::INFO, "[handleRequest] CROSS_SHARD_SENDER broadcasting_accept seqNum=" + to_string(seqNum));
                    broadcastAccept(accept);

                    {
                        lock_guard<mutex> lk(crossShardRequestToSeqNumMx_);
                        crossShardRequestToSeqNum_[request_digest] = seqNum;
                    }

                    {
                        lock_guard<mutex> lk(awaitingLockReleaseHeapMx_);
                        awaitingLockReleaseHeap_.insert(seqNum);
                    }

                    {
                        lock_guard<mutex> lk(ld->mtx);
                        ld->cross_shard_consensus.prepare_consensus.timer.start(
                            milliseconds(static_cast<int>(timeout2PCMs_.load()*0.4)),
                            [this, sequence_number = seqNum]() {
                                this->handlePrepare2PCTimerExpiry(sequence_number, true);
                            });
                    }
                }
                else {
                    //logger_.log(logLevel::INFO, "[handleRequest] CROSS_SHARD_SENDER lock_failed sender=" + to_string(sender));
                    {
                        lock_guard<mutex> lg(acceptedRequestsMx_);
                        acceptedRequests_.erase(request_digest);
                    }
                    {
                        lock_guard<mutex> lock(waitingForLockMx_);
                        waitingForLock_[sender].push_back(make_shared<Request>(request));
                    }
                }
                return;
            }
            else if (datapointToClusterMapping_[receiver] == clusterId_) {
                //logger_.log(logLevel::INFO, "[handleRequest] CROSS_SHARD_RECEIVER sender=" + to_string(sender) + " receiver=" + to_string(receiver));
                if (dbAccess_.lock_datapoint(receiver, -1, request_digest)) {
                    //logger_.log(logLevel::INFO, "[handleRequest] CROSS_SHARD_RECEIVER lock_success receiver=" + to_string(receiver));

                    seqNum = sequenceNumber_.fetch_add(1) + 1;
                    //logger_.log(logLevel::INFO, "[handleRequest] CROSS_SHARD_RECEIVER seqNum=" + to_string(seqNum));

                    dbAccess_.insert_wal_log(seqNum, request_digest, "START");
                    dbAccess_.insert_wal_log(seqNum, request_digest, "LOCK_ACQUIRED", receiver);

                    shared_ptr<LogData> ld = make_shared<LogData>();
                    {
                        shared_lock lk(ballotNumberMx_);
                        ld->ballot_number = ballotNumber_;
                    }
                    ld->is_intra_shard = false;
                    ld->sender_side = false;
                    ld->request = make_shared<Request>(request);
                    ld->request_digest = request_digest;
                    ld->sequence_number = seqNum;

                    Accept accept;
                    accept.set_sequence_number(seqNum);
                    accept.set_phase(PREPARE_CROSS_SHARD);
                    accept.set_node(id_);
                    accept.mutable_request()->CopyFrom(request);
                    accept.mutable_ballot_number()->set_term_number(ld->ballot_number.term_no());
                    accept.mutable_ballot_number()->set_process_id(ld->ballot_number.process_id());

                    //logger_.log(logLevel::INFO, "[handleRequest] CROSS_SHARD_RECEIVER AcceptBuilt seqNum=" + to_string(seqNum) + " phase=PREPARE");

                    ld->cross_shard_consensus.stage = "PREPARE";
                    ld->cross_shard_consensus.prepare_consensus.accept_log.accept = make_shared<Accept>(accept);
                    //logger_.log(logLevel::MSG_IN, "[RPC: handleRequest] - seqNUm - "+ to_string(seqNum) + "| Trying to acquire lock for sequenceLogMx_.");
                    {
                        lock_guard<mutex> lk(sequenceLogMx_);
                        //logger_.log(logLevel::MSG_IN, "[RPC: handleRequest] - seqNUm - "+ to_string(seqNum) + "| Acquired lock for sequenceLogMx_.");
                        sequenceLog_[seqNum] = ld;
                    }
                    //logger_.log(logLevel::MSG_IN, "[RPC: handleRequest] - seqNUm - "+ to_string(seqNum) + "| Released lock for sequenceLogMx_.");
                    {
                        lock_guard<mutex> lk(crossShardRequestToSeqNumMx_);
                        crossShardRequestToSeqNum_[request_digest] = seqNum;
                    }

                    {
                        lock_guard<mutex> lk(awaitingLockReleaseHeapMx_);
                        awaitingLockReleaseHeap_.insert(seqNum);
                    }

                    //logger_.log(logLevel::INFO, "[handleRequest] CROSS_SHARD_RECEIVER broadcasting_accept seqNum=" + to_string(seqNum));
                    broadcastAccept(accept);

                    
                }
                else {
                    //logger_.log(logLevel::INFO, "[handleRequest] CROSS_SHARD_RECEIVER lock_failed receiver=" + to_string(receiver));
                    seqNum = sequenceNumber_.fetch_add(1) + 1;
                    //logger_.log(logLevel::INFO, "[handleRequest] CROSS_SHARD_RECEIVER seqNum=" + to_string(seqNum) + " abort");

                    dbAccess_.insert_wal_log(seqNum, request_digest, "START");
                    // {
                    //     lock_guard<mutex> lg(acceptedRequestsMx_);
                    //     acceptedRequests_.erase(request_digest);
                    // }
                    shared_ptr<LogData> ld = make_shared<LogData>();
                    {
                        shared_lock lk(ballotNumberMx_);
                        ld->ballot_number = ballotNumber_;
                    }
                    ld->is_intra_shard = false;
                    ld->sender_side = false;
                    ld->request = make_shared<Request>(request);
                    ld->request_digest = request_digest;
                    ld->sequence_number = seqNum;
                    ld->abort_receiver = true;

                    Accept accept;
                    accept.set_sequence_number(seqNum);
                    accept.set_phase(ABORT_CROSS_SHARD);
                    accept.set_node(id_);
                    accept.mutable_request()->CopyFrom(request);
                    accept.mutable_ballot_number()->set_term_number(ld->ballot_number.term_no());
                    accept.mutable_ballot_number()->set_process_id(ld->ballot_number.process_id());

                    //logger_.log(logLevel::INFO, "[handleRequest] CROSS_SHARD_RECEIVER AcceptBuilt seqNum=" + to_string(seqNum) + " phase=ABORT");

                    ld->cross_shard_consensus.stage = "ABORT";
                    ld->cross_shard_consensus.abort_consensus.accept_log.accept = make_shared<Accept>(accept);
                    //logger_.log(logLevel::MSG_IN, "[RPC: SendPrepare2PC] - seqNUm - "+ to_string(seqNum) + "| Trying to acquire lock for sequenceLogMx_.");
                    {
                        lock_guard<mutex> lk(sequenceLogMx_);
                        //logger_.log(logLevel::MSG_IN, "[RPC: SendPrepare2PC] - seqNUm - "+ to_string(seqNum) + "| Acquired lock for sequenceLogMx_.");
                        sequenceLog_[seqNum] = ld;
                    }
                    //logger_.log(logLevel::MSG_IN, "[RPC: SendPrepare2PC] - seqNUm - "+ to_string(seqNum) + "| Released lock for sequenceLogMx_.");
                    {
                        lock_guard<mutex> lk(crossShardRequestToSeqNumMx_);
                        crossShardRequestToSeqNum_[request_digest] = seqNum;
                    }

                    {
                        lock_guard<mutex> lk(awaitingLockReleaseHeapMx_);
                        awaitingLockReleaseHeap_.insert(seqNum);
                    }

                    //logger_.log(logLevel::INFO, "[handleRequest] CROSS_SHARD_RECEIVER broadcasting_abort seqNum=" + to_string(seqNum));
                    broadcastAccept(accept);
                }
                return;
            }
            else {
                //logger_.log(logLevel::INFO, "[handleRequest] CROSS_SHARD neither_sender_nor_receiver_in_cluster sender=" + to_string(sender) + " receiver=" + to_string(receiver));
            }
        }
        else {
            //logger_.log(logLevel::INFO, "[handleRequest] UNKNOWN_TYPE");
        }

        //logger_.log(logLevel::INFO, "[handleRequest] EXIT request_digest=" + request_digest);
    }

    void broadcastPrepare2PC(const Prepare_2PC& prepare_2pc, const string& cluster_id)
    {
        //logger_.log(logLevel::INFO, "[Func: broadcastPrepare2PC] ENTER");
        for (auto &node_id : clusters_[cluster_id].node_ids)
        {
            if (node_id == id_) continue;
            auto* call = new AsyncNodeCall;
            call->response_reader = nodes_[node_id].nodeStub->AsyncSendPrepare2PC(&call->context, prepare_2pc, &cq_);
            call->response_reader->Finish(&call->reply, &call->status, (void*)call);
        }
        //logger_.log(logLevel::INFO, "[Func: broadcastPrepare2PC] EXIT - Prepare_2PC dispatched to all peers.");
    }

    void broadcastCommit(const Commit& commit)
    {
        //logger_.log(logLevel::INFO, "[Func: broadcastCommit] ENTER");
        for (auto &node_id : clusters_[clusterId_].node_ids)
        {
            if (node_id == id_) continue;
            auto &node = nodes_[node_id];
            {
                lock_guard<mutex> lk(node.commitStreamQueueMx);
                node.commitStreamQueue.push_back(commit);
            }
            node.commitStreamQueueCv.notify_one();
        }
        //logger_.log(logLevel::INFO, "[Func: broadcastCommit] EXIT - COMMIT dispatched to all peers.");
    }

    void sendAccepted(const Accepted& accepted, const string& node_id)
    {
        //logger_.log(logLevel::INFO, "[Func: broadcastCommit] ENTER");
        auto &node = nodes_[node_id];
        {
            lock_guard<mutex> lk(node.acceptedStreamQueueMx);
            node.acceptedStreamQueue.push_back(move(accepted));
        }
        node.acceptedStreamQueueCv.notify_one();
        //logger_.log(logLevel::INFO, "[Func: broadcastCommit] EXIT - COMMIT dispatched to all peers.");
    }

    void broadcastCommit2PC(const Commit_2PC& commit_2pc, const string& cluster_id)
    {
        //logger_.log(logLevel::INFO, "[Func: broadcastCommit2PC] ENTER");
        for (auto &node_id : clusters_[cluster_id].node_ids)
        {
            if (node_id == id_) continue;
            auto* call = new AsyncNodeCall;
            call->response_reader = nodes_[node_id].nodeStub->AsyncSendCommit2PC(&call->context, commit_2pc, &cq_);
            call->response_reader->Finish(&call->reply, &call->status, (void*)call);
        }
        //logger_.log(logLevel::INFO, "[Func: broadcastCommit2PC] EXIT - COMMIT_2PC dispatched to all peers.");
    }

    void broadcastAbort2PC(const Abort_2PC& abort_2pc, const string& cluster_id)
    {
        //logger_.log(logLevel::INFO, "[Func: broadcastAbort2PC] ENTER");
        for (auto &node_id : clusters_[cluster_id].node_ids)
        {
            if (node_id == id_) continue;
            auto* call = new AsyncNodeCall;
            call->response_reader = nodes_[node_id].nodeStub->AsyncSendAbort2PC(&call->context, abort_2pc, &cq_);
            call->response_reader->Finish(&call->reply, &call->status, (void*)call);
        }
        //logger_.log(logLevel::INFO, "[Func: broadcastAbort2PC] EXIT - Abort_2PC dispatched to all peers.");
    }

    void executeSequence(const int& sequence_number) {
        //logger_.log(logLevel::INFO, "[Func: executeSequence] ENTER - Starting execution for sequence_number=" + to_string(sequence_number));
        // shared_ptr<MainNode::LogData> entry;
        // {
        //     lock_guard<mutex> lk(sequenceLogMx_);
        //     //logger_.log(logLevel::DEBUG, "[Func: executeSequence] ACTION - Searching sequenceLog_ for seq=" + to_string(sequence_number));
        //     auto it = sequenceLog_.find(sequence_number);
        //     if (it != sequenceLog_.end()) {
        //         entry = it->second;
        //         //logger_.log(logLevel::DEBUG, "[Func: executeSequence] STATE - Found LogData for seq=" + to_string(sequence_number));
        //     }
        //     else {
        //         //logger_.log(logLevel::WARN, "[Func: executeSequence] BRANCH: No LogData found for seq=" + to_string(sequence_number));
        //         //logger_.log(logLevel::INFO, "[Func: executeSequence] EXIT - Returning early.");
        //         return;
        //     }
        // }

        {
            if (sequence_number <= lastExecutedSeqNum_.load()) {
                //logger_.log(logLevel::DEBUG, "[Func: executeSequence] BRANCH: Sequence already executed or stale (seq=" + to_string(sequence_number) + ")");
				isExecutionInProgress_.store(false);
                return;
            }
        }
        
        {
            lock_guard<mutex> lk(executionInProgressMx_);
            int seqNumToExecute = lastExecutedSeqNum_.load() + 1;
            //logger_.log(logLevel::DEBUG, "[Func: executeSequence] STATE - Starting execution loop from seqNumToExecute=" + to_string(seqNumToExecute));
            shared_ptr<MainNode::LogData> currEntry;
            while (true) {
                //logger_.log(logLevel::MSG_IN, "[RPC: executeSequence] - seqNUm - "+ to_string(seqNumToExecute) + "| Trying to acquire lock for sequenceLogMx_.");
                {
                    lock_guard<mutex> lk(sequenceLogMx_);
                    //logger_.log(logLevel::MSG_IN, "[RPC: executeSequence] - seqNUm - "+ to_string(seqNumToExecute) + "| Acquired lock for sequenceLogMx_.");
                    auto it = sequenceLog_.find(seqNumToExecute);
                    if (it != sequenceLog_.end()) {
                        currEntry = it->second;
                    }
                    else {
                        logger_.log(logLevel::DEBUG, "[Func: executeSequence] BRANCH: No entry found for seqNumToExecute=" + to_string(seqNumToExecute));
                        // if (seqNumToExecute > sequence_number && seqNumToExecute > sequenceNumber_.load()) {
                        //     //logger_.log(logLevel::DEBUG, "[Func: executeSequence] ACTION - Calling Stop timer (no future entries to execute).");
                        //     stopTnTimer();
                        // }
                        //logger_.log(logLevel::MSG_IN, "[RPC: executeSequence] - seqNUm - "+ to_string(seqNumToExecute) + "| Calling stopTnTimer().");
                        stopTnTimer();
                        //logger_.log(logLevel::INFO, "[Func: executeSequence] EXIT - No further entries to execute.");
                        isExecutionInProgress_.store(false);
						return;
                    }
                }
                //logger_.log(logLevel::MSG_IN, "[RPC: executeSequence] - seqNUm - "+ to_string(seqNumToExecute) + "| Released lock for sequenceLogMx_.");
                {
                    lock_guard<mutex> lk(currEntry->mtx);
                    if (currEntry->is_executed) {
                        //logger_.log(logLevel::DEBUG, "[Func: executeSequence] BRANCH: Entry already executed for seq=" + to_string(seqNumToExecute));
                        if (!currEntry->locks_released && currEntry->is_ready_to_release_locks) {
                            int sender = currEntry->request->operation().transaction().sender();
                            int receiver = currEntry->request->operation().transaction().receiver();
                            bool sender_check = false;
                            bool receiver_check = false;
                            if (currEntry->is_intra_shard) {
                                dbAccess_.unlock_datapoint(sender, currEntry->request_digest);
                                dbAccess_.unlock_datapoint(receiver, currEntry->request_digest);
                                sender_check = true;
                                receiver_check = true;
                            }
                            else {
                                if (currEntry->sender_side) {
                                    dbAccess_.unlock_datapoint(sender, currEntry->request_digest);
                                    sender_check = true;
                                }
                                else {
                                    dbAccess_.unlock_datapoint(receiver, currEntry->request_digest);
                                    receiver_check = true;
                                }
                            }
                            currEntry->locks_released = true;
                            dbAccess_.delete_wal_log(seqNumToExecute, currEntry->request_digest);
                            stopTnTimer();

                            if (iAmLeader_.load()) {
                                //logger_.log(logLevel::INFO, "[Func: executeSequence] - seqNum - "+to_string(seqNumToExecute) + " | Branch: iAmLeader_ = true.");
                                if (sender_check) {
                                    //logger_.log(logLevel::INFO, "[Func: executeSequence] - seqNum - "+to_string(seqNumToExecute) + " | Branch: sender_check = true.");
                                    {
                                        lock_guard<mutex> lk(waitingForLockMx_);
                                        auto q = waitingForLock_[sender];
                                        if (!q.empty()) {
                                            //logger_.log(logLevel::INFO, "[Func: executeSequence] - seqNum - "+to_string(seqNumToExecute) + " | Branch: Queue not empty.");
                                            auto request = q.front();
                                            q.pop_front();
                                            threadPool_.enqueue([this, r = request]() {
                                                this->handleRequest(*r);;
                                            });
                                        }
                                    }
                                }

                                if (receiver_check) {
                                    //logger_.log(logLevel::INFO, "[Func: executeSequence] - seqNum - "+to_string(seqNumToExecute) + " | Branch: receiver_check = true.");
                                    {
                                        lock_guard<mutex> lk(waitingForLockMx_);
                                        auto q = waitingForLock_[receiver];
                                        if (!q.empty()) {
                                            //logger_.log(logLevel::INFO, "[Func: executeSequence] - seqNum - "+to_string(seqNumToExecute) + " | Branch: Queue not empty.");
                                            auto request = q.front();
                                            q.pop_front();
                                            threadPool_.enqueue([this, r = request]() {
                                                this->handleRequest(*r);;
                                            });
                                        }
                                    }
                                }
                            }
                            {
                                lock_guard<mutex> lk(awaitingLockReleaseHeapMx_);
                                awaitingLockReleaseHeap_.erase(seqNumToExecute);
                                if ((awaitingLockReleaseHeap_.empty() || *awaitingLockReleaseHeap_.begin()>nextCheckpointSequenceNumber_.load()) 
                                    && lastExecutedSeqNum_.load() >= nextCheckpointSequenceNumber_.load()
                                    && nextCheckpointSequenceNumber_.load()>lastCheckpointedSequenceNumber_.load()) {
                                    lastCheckpointedSequenceNumber_.store(nextCheckpointSequenceNumber_.load());
                                    nextCheckpointSequenceNumber_.fetch_add(checkpointInterval_.load());
                                    broadcastCheckpoint(lastCheckpointedSequenceNumber_.load());
                                }
                            }
                        }
                        lastExecutedSeqNum_.fetch_add(1);
                        if (lastExecutedSeqNum_.load()%checkpointInterval_.load()==0)
                        {
                            computeCheckpoint(lastExecutedSeqNum_.load());
                        }
                        seqNumToExecute++;
                        continue;
                    }
                    if (currEntry->is_intra_shard) {
                        if (currEntry->is_ready_to_execute) {
                            //logger_.log(logLevel::DEBUG, "[Func: executeSequence] BRANCH: Entry ready for execution (seq=" + to_string(seqNumToExecute) + ")");
                            //logger_.log(logLevel::MSG_IN, "[RPC: executeSequence] - seqNUm - "+ to_string(seqNumToExecute) + "| Calling resetTnTimer().");
                            resetTnTimer();
                            if (currEntry->is_no_op) {
                                //logger_.log(logLevel::DEBUG, "[Func: executeSequence] BRANCH: NoOP -> marking executed without operation.");
                                currEntry->is_executed = true;
                                currEntry->locks_released = true;
                                lastExecutedSeqNum_.fetch_add(1);
                                if (lastExecutedSeqNum_.load()%checkpointInterval_.load()==0)
                                {
                                    computeCheckpoint(lastExecutedSeqNum_.load());
                                }
                            }
                            else {
                                //logger_.log(logLevel::INFO, "[Func: executeSequence] ACTION - Executing transaction for seq=" + to_string(seqNumToExecute));
                                currEntry->reply = make_shared<Reply>(executeTransaction(currEntry->request, currEntry->is_intra_shard, currEntry->sender_side, seqNumToExecute, currEntry->ballot_number));
                                currEntry->is_executed = true;
                                lastExecutedSeqNum_.fetch_add(1);
                                {
                                    lock_guard<mutex> lk1(clientTransactionsExecutionLogMx_);
                                    clientTransactionsExecutionLog_[currEntry->request_digest] = currEntry->reply;
                                    //logger_.log(logLevel::DEBUG, "[Func: executeSequence] STATE - Transaction logged for client");
                                }
                                // if (iAmLeader_.load()) sendReplyToClient(*currEntry->reply);
                                //logger_.log(logLevel::DEBUG, "[Func: executeSequence] STATE - Calling send reply function for seq=" + to_string(seqNumToExecute));
                                threadPool_.enqueue([this, reply = currEntry->reply]() {
                                    this->sendReplyToClient(*reply);;
                                });

                                int sender = currEntry->request->operation().transaction().sender();
                                int receiver = currEntry->request->operation().transaction().receiver();
                                dbAccess_.unlock_datapoint(sender, currEntry->request_digest);
                                dbAccess_.unlock_datapoint(receiver, currEntry->request_digest);
                                currEntry->locks_released = true;
                                dbAccess_.delete_wal_log(seqNumToExecute, currEntry->request_digest);
                                stopTnTimer();

                                if (iAmLeader_.load()) {
                                    //logger_.log(logLevel::INFO, "[Func: executeSequence] - seqNum - "+to_string(seqNumToExecute) + " | Branch: iAmLeader_ = true.");
                                    {
                                        lock_guard<mutex> lk(waitingForLockMx_);
                                        auto q = waitingForLock_[sender];
                                        if (!q.empty()) {
                                            //logger_.log(logLevel::INFO, "[Func: executeSequence] - seqNum - "+to_string(seqNumToExecute) + " | Branch: Queue not empty for sender.");
                                            auto request = q.front();
                                            q.pop_front();
                                            threadPool_.enqueue([this, r = request]() {
                                                this->handleRequest(*r);;
                                            });
                                        }

                                        q = waitingForLock_[receiver];
                                        if (!q.empty()) {
                                            //logger_.log(logLevel::INFO, "[Func: executeSequence] - seqNum - "+to_string(seqNumToExecute) + " | Branch: Queue not empty.");
                                            auto request = q.front();
                                            q.pop_front();
                                            threadPool_.enqueue([this, r = request]() {
                                                this->handleRequest(*r);;
                                            });
                                        }
                                    }
                                }
                                if (lastExecutedSeqNum_.load()%checkpointInterval_.load()==0)
                                {
                                    computeCheckpoint(lastExecutedSeqNum_.load());
                                }
                                {
                                    lock_guard<mutex> lk(awaitingLockReleaseHeapMx_);
                                    awaitingLockReleaseHeap_.erase(seqNumToExecute);
                                    if ((awaitingLockReleaseHeap_.empty() || *awaitingLockReleaseHeap_.begin()>nextCheckpointSequenceNumber_.load()) 
                                        && lastExecutedSeqNum_.load() >= nextCheckpointSequenceNumber_.load()
                                        && nextCheckpointSequenceNumber_.load()>lastCheckpointedSequenceNumber_.load()) {
                                        lastCheckpointedSequenceNumber_.store(nextCheckpointSequenceNumber_.load());
                                        nextCheckpointSequenceNumber_.fetch_add(checkpointInterval_.load());
                                        broadcastCheckpoint(lastCheckpointedSequenceNumber_.load());
                                    }
                                    else {
                                        //logger_.log(logLevel::DEBUG, "[Func: executeSequence] STATE - Still locks are pending and cannot mark checkpoint as stable=" + to_string(seqNumToExecute));
                                    }
                                }
                            }
                        }
                        else {
                            logger_.log(logLevel::DEBUG, "[Func: executeSequence] BRANCH: Entry not ready for execution (seq=" + to_string(seqNumToExecute) + ")");
                            if (seqNumToExecute > sequence_number && seqNumToExecute <= sequenceNumber_.load()) {
                                //logger_.log(logLevel::DEBUG, "[Func: executeSequence] - seqNUm - "+ to_string(seqNumToExecute) + "| ACTION - Resetting timer (waiting for next sequence). Calling resetTnTimer()");
                                resetTnTimer();
                            }
                            // else if (seqNumToExecute > sequence_number && seqNumToExecute > sequenceNumber_.load()) {
                            //     //logger_.log(logLevel::INFO, "[Func: executeSequence] EXIT - No pending sequence numbers, hence stopping the timer.");
                            //     stopTnTimer();
                            // }
                            isExecutionInProgress_.store(false);
							return;
                        }
                    }
                    else {
                        if (currEntry->cross_shard_consensus.stage == "ABORT" && currEntry->cross_shard_consensus.abort_consensus.is_committed) {
                            //logger_.log(logLevel::DEBUG, "[Func: executeSequence] BRANCH: ABORT entry committed -> marking executed without operation.");
                            lastExecutedSeqNum_.fetch_add(1);
                            if (lastExecutedSeqNum_.load()%checkpointInterval_.load()==0)
                            {
                                computeCheckpoint(lastExecutedSeqNum_.load());
                            }
                        }
                        else if (currEntry->is_ready_to_execute) {
                            //logger_.log(logLevel::DEBUG, "[Func: executeSequence] BRANCH: Entry ready for execution (seq=" + to_string(seqNumToExecute) + ")");
                            //logger_.log(logLevel::MSG_IN, "[RPC: executeSequence] - seqNUm - "+ to_string(seqNumToExecute) + "| Calling resetTnTimer().");
                            resetTnTimer();

                            //logger_.log(logLevel::INFO, "[Func: executeSequence] ACTION - Executing transaction for seq=" + to_string(seqNumToExecute));
                            currEntry->reply = make_shared<Reply>(executeTransaction(currEntry->request, currEntry->is_intra_shard, currEntry->sender_side, seqNumToExecute, currEntry->ballot_number));
                            currEntry->is_executed = true;
                            lastExecutedSeqNum_.fetch_add(1);
                            // {
                            //     lock_guard<mutex> lk1(clientTransactionsExecutionLogMx_);
                            //     clientTransactionsExecutionLog_[currEntry->request_digest] = currEntry->reply;
                            //     //logger_.log(logLevel::DEBUG, "[Func: executeSequence] STATE - Transaction logged for client");
                            // }
                            if (lastExecutedSeqNum_.load()%checkpointInterval_.load()==0)
                            {
                                computeCheckpoint(lastExecutedSeqNum_.load());
                            }
                            if (currEntry->is_ready_to_release_locks && !currEntry->locks_released) {
                                if (currEntry->sender_side) {
                                    threadPool_.enqueue([this, reply = currEntry->reply]() {
                                        this->sendReplyToClient(*reply);;
                                    });
                                    int sender = currEntry->request->operation().transaction().sender();
                                    dbAccess_.unlock_datapoint(sender, currEntry->request_digest);
                                    stopTnTimer();

                                    if (iAmLeader_.load()) {
                                        //logger_.log(logLevel::INFO, "[Func: executeSequence] - seqNum - "+to_string(seqNumToExecute) + " | Branch: iAmLeader_ = true.");
                                        lock_guard<mutex> lk(waitingForLockMx_);
                                        auto q = waitingForLock_[sender];
                                        if (!q.empty()) {
                                            //logger_.log(logLevel::INFO, "[Func: executeSequence] - seqNum - "+to_string(seqNumToExecute) + " | Branch: Queue not empty for sender.");
                                            auto request = q.front();
                                            q.pop_front();
                                            threadPool_.enqueue([this, r = request]() {
                                                this->handleRequest(*r);;
                                            });
                                        }
                                    }
                                }
                                else {
                                    int receiver = currEntry->request->operation().transaction().receiver();
                                    dbAccess_.unlock_datapoint(receiver, currEntry->request_digest);
                                    stopTnTimer();

                                    if (iAmLeader_.load()) {
                                        //logger_.log(logLevel::INFO, "[Func: executeSequence] - seqNum - "+to_string(seqNumToExecute) + " | Branch: iAmLeader_ = true.");
                                        lock_guard<mutex> lk(waitingForLockMx_);
                                        auto q = waitingForLock_[receiver];
                                        if (!q.empty()) {
                                            //logger_.log(logLevel::INFO, "[Func: executeSequence] - seqNum - "+to_string(seqNumToExecute) + " | Branch: Queue not empty.");
                                            auto request = q.front();
                                            q.pop_front();
                                            threadPool_.enqueue([this, r = request]() {
                                                this->handleRequest(*r);;
                                            });
                                        }
                                    }
                                }

                                currEntry->locks_released = true;
                                dbAccess_.delete_wal_log(seqNumToExecute, currEntry->request_digest);
                                {
                                    lock_guard<mutex> lk(awaitingLockReleaseHeapMx_);
                                    awaitingLockReleaseHeap_.erase(seqNumToExecute);
                                    if ((awaitingLockReleaseHeap_.empty() || *awaitingLockReleaseHeap_.begin()>nextCheckpointSequenceNumber_.load()) 
                                        && lastExecutedSeqNum_.load() >= nextCheckpointSequenceNumber_.load()
                                        && nextCheckpointSequenceNumber_.load()>lastCheckpointedSequenceNumber_.load()) {
                                        lastCheckpointedSequenceNumber_.store(nextCheckpointSequenceNumber_.load());
                                        nextCheckpointSequenceNumber_.fetch_add(checkpointInterval_.load());
                                        broadcastCheckpoint(lastCheckpointedSequenceNumber_.load());
                                    }
                                }
                            }
                        }
                        else {
                            logger_.log(logLevel::DEBUG, "[Func: executeSequence] BRANCH: Entry not ready for execution (seq=" + to_string(seqNumToExecute) + ")");
                            if (seqNumToExecute > sequence_number && seqNumToExecute <= sequenceNumber_.load()) {
                                //logger_.log(logLevel::DEBUG, "[Func: executeSequence] - seqNUm - "+ to_string(seqNumToExecute) + "| ACTION - Resetting timer (waiting for next sequence). Calling resetTnTimer()");
                                resetTnTimer();
                            }
                            // else if (seqNumToExecute > sequence_number && seqNumToExecute > sequenceNumber_.load()) {
                            //     //logger_.log(logLevel::INFO, "[Func: executeSequence] EXIT - No pending sequence numbers, hence stopping the timer.");
                            //     stopTnTimer();
                            // }
                            isExecutionInProgress_.store(false);
							return;
                        }
                    }

                }
                seqNumToExecute++;
            }
        }
    }

    void computeCheckpoint(const int& seqNum) {
        //logger_.log(logLevel::INFO, "[Func: computeCheckpoint] ACTION - Generating checkpoint at seq=" + to_string(seqNum));
        shared_ptr<CheckpointData> checkpointEntry;
        {
            lock_guard<mutex> lk(checkpointLogMx_);
            auto it = checkpointLog_.find(seqNum);
            if (it != checkpointLog_.end()) {
                checkpointEntry = it->second;
            }
            else {
                checkpointEntry = make_shared<CheckpointData>();
                checkpointLog_[seqNum] = checkpointEntry;
            }
        }
        {
            lock_guard<mutex> l(checkpointEntry->mtx);
            checkpointEntry->sequence_number = seqNum;
            
            Checkpoint checkpoint = createCheckpointMessage(checkpointEntry->sequence_number); 
            //logger_.log(logLevel::DEBUG, "[Func: computeCheckpoint] STATE - Checkpoint digest=" + checkpoint.data_digest());
            checkpointEntry->local_checkpoint = make_shared<Checkpoint>(checkpoint);
            checkpointEntry->valid_checkpoint_count++;
            checkpointEntry->valid_checkpoints_received.push_back(checkpointEntry->local_checkpoint);
            checkpointEntry->nodes_received.insert(id_);
        }
    }

    Checkpoint createCheckpointMessage(const int& seqNum) {
        //logger_.log(logLevel::DEBUG, "[Func: createCheckpointMessage] ENTER");
        Checkpoint checkpoint;
        map<int, int> data_state;
        bool ok = dbAccess_.retrieve_data_state_for_keys(touchedDatapoints_, data_state);
        if (ok) {
            //logger_.log(logLevel::DEBUG, "[Func: createCheckpointMessage] Branch: retrieve_data_state_for_keys->successful.");
            Checkpoint checkpoint;
            checkpoint.set_node(id_);
            checkpoint.set_data_digest(computeDigestFromOrderedMap(data_state));
            auto* data = checkpoint.mutable_data_state();
            for (auto [key, value] : data_state) {
                // //logger_.log(logLevel::DEBUG, "[Func: createCheckpointMessage] Loop: key: "+to_string(key)+", value: "+to_string(value));
                (*data)[key] = value;
            }
            checkpoint.set_last_checkpointed_sequence_number(seqNum);
            return checkpoint;
        }
        //logger_.log(logLevel::DEBUG, "[Func: createCheckpointMessage] Branch: retrieve_data_state_for_keys->unsuccessful.");
        return checkpoint;
    }

    void broadcastCheckpoint(const int& seqNum)
    {
        //logger_.log(logLevel::INFO, "[Func: broadcastCheckpoint] ENTER");
        shared_ptr<CheckpointData> checkpointEntry;
        {
            lock_guard<mutex> lk(checkpointLogMx_);
            auto it = checkpointLog_.find(seqNum);
            if (it != checkpointLog_.end()) {
                checkpointEntry = it->second;
            }
        }
        Checkpoint checkpoint;
        {
            lock_guard<mutex> lk(checkpointEntry->mtx);
            checkpoint = *checkpointEntry->local_checkpoint;
        }
        for (auto &node_id : clusters_[clusterId_].node_ids)
        {
            if (node_id == id_) continue;
            auto* call = new AsyncNodeCall;
            call->response_reader = nodes_[node_id].nodeStub->AsyncSendCheckpoint(&call->context, checkpoint, &cq_);
            call->response_reader->Finish(&call->reply, &call->status, (void*)call);
        }
        //logger_.log(logLevel::INFO, "[Func: broadcastCheckpoint] EXIT - Checkpoint dispatched to all peers.");
    }
    
    string computeDigestFromOrderedMap(const map<int, int>& mp) {
        //logger_.log(logLevel::DEBUG, "[Func: computeDigestFromOrderedMap] Enter.");
        string data;
        data.reserve(mp.size() * 20);

        for (const auto& kv : mp) {
            data += to_string(kv.first);
            data += "=";
            data += to_string(kv.second);
            data += ";";
        }
        // //logger_.log(logLevel::DEBUG, "[Func: computeDigestFromOrderedMap] Computed data string: "+ data);
        unsigned char hash[SHA256_DIGEST_LENGTH];
        SHA256(reinterpret_cast<const unsigned char*>(data.c_str()), data.size(), hash);
        // //logger_.log(logLevel::DEBUG, "[Func: computeDigestFromOrderedMap] Computed hash: "+ to_string(hash));

        string hexDigest;
        hexDigest.reserve(SHA256_DIGEST_LENGTH * 2);

        const char* hex = "0123456789abcdef";
        for (int i = 0; i < SHA256_DIGEST_LENGTH; i++) {
            hexDigest.push_back(hex[hash[i] >> 4]);
            hexDigest.push_back(hex[hash[i] & 0xF]);
        }
        // //logger_.log(logLevel::DEBUG, "[Func: computeDigestFromOrderedMap] Computed hexDigest: "+ hexDigest);
        return hexDigest;
    }

    void releaseLockAndDeleteWAL(const int& seqNum) {
        //logger_.log(logLevel::INFO, "[Func: releaseLockAndDeleteWAL] - seqNum - "+to_string(seqNum));

        shared_ptr<LogData> ld;
        {
            lock_guard<mutex> lk(sequenceLogMx_);
            ld = sequenceLog_[seqNum];
        }
        //logger_.log(logLevel::INFO, "[Func: releaseLockAndDeleteWAL] - seqNum - "+to_string(seqNum) + " | Retrieved LogData.");

        bool is_intra_shard = false;
        bool sender_side = false;
        int sender;
        int receiver;
        bool lock_release_and_delete_wal = false;
        string request_digest;
        bool is_no_op = false;
        {
            lock_guard<mutex> lk(ld->mtx);
            if (!ld->locks_released && ld->is_ready_to_release_locks) {
                if (ld->is_no_op) {
                    is_no_op = true;
                }
                else if (ld->is_intra_shard) {
                    is_intra_shard = true;
                    sender = ld->request->operation().transaction().sender();
                    receiver = ld->request->operation().transaction().receiver();
                    request_digest = ld->request_digest;
                }
                else if (!ld->is_intra_shard && ld->sender_side) {
                    is_intra_shard = false;
                    sender_side = true;
                    sender = ld->request->operation().transaction().sender();
                    request_digest = ld->request_digest;
                }
                else if (!ld->is_intra_shard && !ld->sender_side) {
                    is_intra_shard = false;
                    sender_side = false;
                    receiver = ld->request->operation().transaction().receiver();
                    request_digest = ld->request_digest;
                }
                lock_release_and_delete_wal = true;
                ld->locks_released = true;
                {
                    lock_guard<mutex> lk1(clientTransactionsExecutionLogMx_);
                    clientTransactionsExecutionLog_[ld->request_digest] = ld->reply;
                    //logger_.log(logLevel::DEBUG, "[Func: releaseLockAndDeleteWAL] - seqNum - "+to_string(seqNum) + " STATE - Transaction logged for client");
                }
            }
        }
        if (lock_release_and_delete_wal) {
            //logger_.log(logLevel::INFO, "[Func: releaseLockAndDeleteWAL] - seqNum - "+to_string(seqNum) + " | Branch: lock_release_and_delete_wal = true.");
            bool sender_check = false;
            bool receiver_check = false;
            if (!is_no_op) {
                //logger_.log(logLevel::INFO, "[Func: releaseLockAndDeleteWAL] - seqNum - "+to_string(seqNum) + " | Branch: is_no_op = false.");

                if (is_intra_shard) {
                    //logger_.log(logLevel::INFO, "[Func: releaseLockAndDeleteWAL] - seqNum - "+to_string(seqNum) + " | Branch: is_intra_shard = true.");
                    dbAccess_.unlock_datapoint(sender, request_digest);
                    dbAccess_.unlock_datapoint(receiver, request_digest);
                    sender_check = true;
                    receiver_check = true;
                }
                else {
                    //logger_.log(logLevel::INFO, "[Func: releaseLockAndDeleteWAL] - seqNum - "+to_string(seqNum) + " | Branch: is_intra_shard = false.");

                    if (sender_side) {
                        //logger_.log(logLevel::INFO, "[Func: releaseLockAndDeleteWAL] - seqNum - "+to_string(seqNum) + " | Branch: sender_side = true.");
                        dbAccess_.unlock_datapoint(sender, request_digest);
                        sender_check = true;
                    }
                    else {
                        //logger_.log(logLevel::INFO, "[Func: releaseLockAndDeleteWAL] - seqNum - "+to_string(seqNum) + " | Branch: sender_side = false.");
                        dbAccess_.unlock_datapoint(receiver, request_digest);
                        receiver_check = true;
                    }
                }
            }
            dbAccess_.delete_wal_log(seqNum, request_digest);
            //logger_.log(logLevel::INFO, "[Func: releaseLockAndDeleteWAL] - seqNum - "+to_string(seqNum) + " | Branch: Calling stopTnTimer().");
            stopTnTimer();

            if (iAmLeader_.load()) {
                //logger_.log(logLevel::INFO, "[Func: releaseLockAndDeleteWAL] - seqNum - "+to_string(seqNum) + " | Branch: iAmLeader_ = true.");
                if (sender_check) {
                    //logger_.log(logLevel::INFO, "[Func: releaseLockAndDeleteWAL] - seqNum - "+to_string(seqNum) + " | Branch: sender_check = true.");
                    {
                        lock_guard<mutex> lk(waitingForLockMx_);
                        auto q = waitingForLock_[sender];
                        if (!q.empty()) {
                            //logger_.log(logLevel::INFO, "[Func: releaseLockAndDeleteWAL] - seqNum - "+to_string(seqNum) + " | Branch: Queue not empty.");
                            auto request = q.front();
                            q.pop_front();
                            threadPool_.enqueue([this, r = request]() {
                                this->handleRequest(*r);;
                            });
                        }
                    }
                }

                if (receiver_check) {
                    //logger_.log(logLevel::INFO, "[Func: releaseLockAndDeleteWAL] - seqNum - "+to_string(seqNum) + " | Branch: receiver_check = true.");
                    {
                        lock_guard<mutex> lk(waitingForLockMx_);
                        auto q = waitingForLock_[receiver];
                        if (!q.empty()) {
                            //logger_.log(logLevel::INFO, "[Func: releaseLockAndDeleteWAL] - seqNum - "+to_string(seqNum) + " | Branch: Queue not empty.");
                            auto request = q.front();
                            q.pop_front();
                            threadPool_.enqueue([this, r = request]() {
                                this->handleRequest(*r);;
                            });
                        }
                    }
                }
            }
        }
    }

    Reply executeTransaction(shared_ptr<Request> request, bool is_intra_shard, bool sender_side, int seqNum, Ballot ballot_number) {
        //logger_.log(logLevel::INFO, "[Func: executeTransaction] ENTER - Executing transaction for which is_intra_shard is " + to_string(is_intra_shard) + " and sender_side is " + to_string(sender_side));
        Reply reply;
        if (iAmLeader_.load()) reply.set_node(id_);
        else {
            // lock_guard<mutex> lk(leaderIdMx_);
            reply.set_node("n"+ to_string(ballot_number.process_id()));
        }
        {
            reply.mutable_ballot_number()->set_term_number(ballot_number.term_no());
            reply.mutable_ballot_number()->set_process_id(ballot_number.process_id());
        }
        reply.set_timestamp(request->timestamp());
        reply.mutable_operation()->CopyFrom(request->operation());
        string request_digest = serializeDeterministic(*request);

        //logger_.log(logLevel::DEBUG, "[Func: executeTransaction] STATE - Preparing result based on operation type.");
        int sender = request->operation().transaction().sender();
        int receiver = request->operation().transaction().receiver();
        int unit = request->operation().transaction().unit();
        if (is_intra_shard) {
            //logger_.log(logLevel::DEBUG, "[Func: executeTransaction] BRANCH: INTRA SHARD transaction -> executing operation.");
            int sender_balance = dbAccess_.read_datapoint(sender);
            touchedDatapoints_.insert(sender);
            touchedDatapoints_.insert(receiver);
            if (unit > sender_balance) {
                //logger_.log(logLevel::DEBUG, "[Func: executeTransaction] BRANCH: Insufficient balance.");
                reply.set_successfully_processed(false);
                reply.set_error_message("Insufficient Balance");
                reply.set_balance_value(sender_balance);
            }
            else {
                //logger_.log(logLevel::DEBUG, "[Func: executeTransaction] BRANCH: Sufficient balance.");
                int receiver_balance = dbAccess_.read_datapoint(receiver);
                sender_balance -= unit;
                receiver_balance += unit;
                dbAccess_.write_datapoint(sender, sender_balance);
                if (dbAccess_.insert_wal_log(seqNum, request_digest, "DATA_UPDATE", sender, sender_balance+unit, sender_balance)) {
                    //logger_.log(logLevel::INFO, "[Func: executeTransaction] WAL : Data update logged.");
                }
                dbAccess_.write_datapoint(receiver, receiver_balance);
                if (dbAccess_.insert_wal_log(seqNum, request_digest, "DATA_UPDATE", receiver, receiver-unit, receiver_balance)) {
                    //logger_.log(logLevel::INFO, "[Func: executeTransaction] WAL : Data update logged.");
                }
                reply.set_successfully_processed(true);
                reply.set_balance_value(sender_balance);
            }
        }
        else {
            //logger_.log(logLevel::DEBUG, "[Func: executeTransaction] BRANCH: CROSS SHARD transaction -> executing operation.");
            if (sender_side) {
                //logger_.log(logLevel::DEBUG, "[Func: executeTransaction] BRANCH: Sender Side -> Deducting balance.");
                touchedDatapoints_.insert(sender);
                int sender_balance = dbAccess_.read_datapoint(sender);
                sender_balance -= unit;
                dbAccess_.write_datapoint(sender, sender_balance);
                if (dbAccess_.insert_wal_log(seqNum, request_digest, "DATA_UPDATE", sender, sender_balance+unit, sender_balance)) {
                    //logger_.log(logLevel::INFO, "[Func: executeTransaction] WAL : Data update logged.");
                }
                reply.set_successfully_processed(true);
                reply.set_balance_value(sender_balance);
            }
            else {
                //logger_.log(logLevel::DEBUG, "[Func: executeTransaction] BRANCH: Receiver Side -> Crediting balance.");
                touchedDatapoints_.insert(receiver);
                int receiver_balance = dbAccess_.read_datapoint(receiver);
                receiver_balance += unit;
                dbAccess_.write_datapoint(receiver, receiver_balance);
                if (dbAccess_.insert_wal_log(seqNum, request_digest, "DATA_UPDATE", receiver, receiver_balance-unit, receiver_balance)) {
                    //logger_.log(logLevel::INFO, "[Func: executeTransaction] WAL : Data update logged.");
                }
                reply.set_successfully_processed(true);
            }
        }
        
        //logger_.log(logLevel::INFO, "[Func: executeTransaction] EXIT - Transaction executed successfully, reply signed and returned.");
        return reply;
    }

    void handlePrepare2PCTimerExpiry(const int& sequence_number, const bool isFirst=false) {
        shared_ptr<LogData> ld = nullptr;
        //logger_.log(logLevel::MSG_IN, "[RPC: handlePrepare2PCTimerExpiry] - seqNUm - "+ to_string(sequence_number) + "| Trying to acquire lock for sequenceLogMx_.");
        {
            lock_guard<mutex> lk(sequenceLogMx_);
            //logger_.log(logLevel::MSG_IN, "[RPC: handlePrepare2PCTimerExpiry] - seqNUm - "+ to_string(sequence_number) + "| Acquired lock for sequenceLogMx_.");
            ld = sequenceLog_[sequence_number];
        }
        //logger_.log(logLevel::MSG_IN, "[RPC: handlePrepare2PCTimerExpiry] - seqNUm - "+ to_string(sequence_number) + "| Released lock for sequenceLogMx_.");

        {
            lock_guard<mutex> lk(ld->mtx);
            if (ld->cross_shard_consensus.stage == "PREPARE") {
                if (!ld->cross_shard_consensus.prepare_consensus.is_committed || ld->cross_shard_consensus.prepare_consensus.prepared_2pc==nullptr) {
                    if (isFirst){
                        broadcastPrepare2PC(*ld->cross_shard_consensus.prepare_consensus.prepare_2pc, datapointToClusterMapping_[ld->request->operation().transaction().receiver()]);
                        ld->cross_shard_consensus.prepare_consensus.timer.start(
                            milliseconds(static_cast<int>(timeout2PCMs_.load())),
                            [this, seqNum = sequence_number]() {
                                this->handlePrepare2PCTimerExpiry(seqNum, false);
                            });
                    }
                    else {
                        ld->cross_shard_consensus.stage = "ABORT";
                        // {
                        //     lock_guard<mutex> lg(acceptedRequestsMx_);
                        //     acceptedRequests_.erase(ld->request_digest);
                        // }
                        Accept accept;
                        accept.set_sequence_number(sequence_number);
                        accept.set_phase(ABORT_CROSS_SHARD);
                        accept.set_node(id_);
                        accept.mutable_request()->CopyFrom(*ld->request);
                        {
                            shared_lock lk1(ballotNumberMx_);
                            ld->ballot_number = ballotNumber_;
                        }
                        accept.mutable_ballot_number()->set_term_number(ld->ballot_number.term_no());
                        accept.mutable_ballot_number()->set_process_id(ld->ballot_number.process_id());

                        ld->cross_shard_consensus.abort_consensus.accept_log.accept = make_shared<Accept>(accept);
                        ld->abort_sender = true;
                        broadcastAccept(accept);
                    }
                }
            }
        }
    }
    
    void handleCommit2PCTimerExpiry(const int& sequence_number) {
        shared_ptr<LogData> ld = nullptr;
        //logger_.log(logLevel::MSG_IN, "[RPC: handleCommit2PCTimerExpiry] - seqNUm - "+ to_string(sequence_number) + "| Trying to acquire lock for sequenceLogMx_.");
        {
            lock_guard<mutex> lk(sequenceLogMx_);
            //logger_.log(logLevel::MSG_IN, "[RPC: handleCommit2PCTimerExpiry] - seqNUm - "+ to_string(sequence_number) + "| Acquired lock for sequenceLogMx_.");
            ld = sequenceLog_[sequence_number];
        }
        //logger_.log(logLevel::MSG_IN, "[RPC: handleCommit2PCTimerExpiry] - seqNUm - "+ to_string(sequence_number) + "| Released lock for sequenceLogMx_.");
        bool send_commit_2pc = false;
        Commit_2PC commit_2pc;
        string cluster_id;
        {
            lock_guard<mutex> lk(ld->mtx);
            if (ld->cross_shard_consensus.stage == "COMMIT") {
                if (ld->cross_shard_consensus.commit_consensus.ack_2pc == nullptr) {
                    commit_2pc.set_timestamp(ld->request->timestamp());
                    commit_2pc.mutable_request()->CopyFrom(*ld->request);
                    commit_2pc.set_node(id_);
                    send_commit_2pc = true;
                    cluster_id = datapointToClusterMapping_[ld->request->operation().transaction().receiver()];
                    ld->cross_shard_consensus.commit_consensus.timer.start(
                        milliseconds(timeout2PCMs_.load()),
                        [this, seq = sequence_number]() {
                            this->handleCommit2PCTimerExpiry(seq);
                        });
                }
            }
        }
        if (send_commit_2pc) broadcastCommit2PC(commit_2pc, cluster_id);
    }

    void handleAbort2PCTimerExpiry(const int& sequence_number) {
        shared_ptr<LogData> ld = nullptr;
        //logger_.log(logLevel::MSG_IN, "[RPC: handleAbort2PCTimerExpiry] - seqNUm - "+ to_string(sequence_number) + "| Trying to acquire lock for sequenceLogMx_.");
        {
            lock_guard<mutex> lk(sequenceLogMx_);
            //logger_.log(logLevel::MSG_IN, "[RPC: handleAbort2PCTimerExpiry] - seqNUm - "+ to_string(sequence_number) + "| Acquired lock for sequenceLogMx_.");
            ld = sequenceLog_[sequence_number];
        }
        //logger_.log(logLevel::MSG_IN, "[RPC: handleAbort2PCTimerExpiry] - seqNUm - "+ to_string(sequence_number) + "| Released lock for sequenceLogMx_.");
        Abort_2PC abort_2pc;
        bool send_abort_2pc = false;
        string cluster_id;
        {
            lock_guard<mutex> lk(ld->mtx);
            if (ld->cross_shard_consensus.stage == "ABORT") {
                if (ld->cross_shard_consensus.abort_consensus.ack_2pc == nullptr) {
                    abort_2pc.set_node(id_);
                    abort_2pc.set_timestamp(ld->request->timestamp());
                    abort_2pc.mutable_request()->CopyFrom(*ld->request);
                    ld->cross_shard_consensus.abort_consensus.abort_2pc = make_shared<Abort_2PC>(abort_2pc);
                    send_abort_2pc = true;
                    cluster_id = datapointToClusterMapping_[ld->request->operation().transaction().receiver()];
                    ld->cross_shard_consensus.abort_consensus.timer.start(
                        milliseconds(timeout2PCMs_.load()),
                        [this, seq = sequence_number]() {
                            this->handleAbort2PCTimerExpiry(seq);
                        });
                }
            }
        }
        if (send_abort_2pc) broadcastAbort2PC(abort_2pc, cluster_id);
    }

    Promise createPromiseMessage(Ballot ballot_number) {
        Promise promise;
        // promise.set_last_checkpointed_sequence_number(lastCheckpointedSequenceNumber_.load());
        promise.set_last_checkpointed_sequence_number(0);
        promise.set_node(id_);
        promise.mutable_ballot_number()->set_term_number(ballot_number.term_no());
        promise.mutable_ballot_number()->set_process_id(ballot_number.process_id());
        auto* accept_log_map = promise.mutable_accept_log();
        // int start = promise.last_checkpointed_sequence_number() + 1;
        int start = 1;
        int end = sequenceNumber_.load();
        for (int seqNum = start; seqNum<= end; seqNum++) {
            shared_ptr<LogData> ld= nullptr;
            AcceptData accept_data;
            //logger_.log(logLevel::MSG_IN, "[RPC: createPromiseMessage] - seqNUm - "+ to_string(seqNum) + "| Trying to acquire lock for sequenceLogMx_.");
            {
                lock_guard<mutex> lk(sequenceLogMx_);
                //logger_.log(logLevel::MSG_IN, "[RPC: createPromiseMessage] - seqNUm - "+ to_string(seqNum) + "| Acquired lock for sequenceLogMx_.");
                auto it = sequenceLog_.find(seqNum);
                if (it == sequenceLog_.end()) continue;
                else ld = it->second;
            }
            //logger_.log(logLevel::MSG_IN, "[RPC: createPromiseMessage] - seqNUm - "+ to_string(seqNum) + "| Released lock for sequenceLogMx_.");
            {
                lock_guard<mutex> lk(ld->mtx);
                if (ld->is_intra_shard) {
                    if (ld->intra_shard_consensus.accept_log.accept==nullptr) continue;
                    accept_data.mutable_accept()->CopyFrom(*ld->intra_shard_consensus.accept_log.accept);
                    accept_data.set_is_committed(ld->intra_shard_consensus.is_committed);
                    accept_data.set_abort_sender(ld->abort_sender);
                    accept_data.set_abort_receiver(ld->abort_receiver);
                }
                else {
                    if (ld->cross_shard_consensus.stage=="PREPARE") {
                        if (ld->cross_shard_consensus.prepare_consensus.accept_log.accept==nullptr) continue;
                        accept_data.mutable_accept()->CopyFrom(*ld->cross_shard_consensus.prepare_consensus.accept_log.accept);
                        accept_data.set_is_committed(ld->cross_shard_consensus.prepare_consensus.is_committed);
                        accept_data.set_abort_sender(ld->abort_sender);
                        accept_data.set_abort_receiver(ld->abort_receiver);
                    }
                    else if (ld->cross_shard_consensus.stage=="COMMIT") {
                        if (ld->cross_shard_consensus.commit_consensus.accept_log.accept==nullptr) {
                            if (ld->cross_shard_consensus.prepare_consensus.accept_log.accept==nullptr) continue;
                            accept_data.mutable_accept()->CopyFrom(*ld->cross_shard_consensus.prepare_consensus.accept_log.accept);
                            accept_data.set_is_committed(ld->cross_shard_consensus.prepare_consensus.is_committed);
                            accept_data.set_abort_sender(ld->abort_sender);
                            accept_data.set_abort_receiver(ld->abort_receiver);
                        }
                        else {
                            accept_data.mutable_accept()->CopyFrom(*ld->cross_shard_consensus.commit_consensus.accept_log.accept);
                            accept_data.set_is_committed(ld->cross_shard_consensus.commit_consensus.is_committed);
                            accept_data.set_abort_sender(ld->abort_sender);
                            accept_data.set_abort_receiver(ld->abort_receiver);
                        }
                    }
                    else if (ld->cross_shard_consensus.stage=="ABORT") {
                        if (ld->cross_shard_consensus.abort_consensus.accept_log.accept==nullptr) {
                            if (ld->cross_shard_consensus.prepare_consensus.accept_log.accept==nullptr) continue;
                            accept_data.mutable_accept()->CopyFrom(*ld->cross_shard_consensus.prepare_consensus.accept_log.accept);
                            accept_data.set_is_committed(ld->cross_shard_consensus.prepare_consensus.is_committed);
                            accept_data.set_abort_sender(ld->abort_sender);
                            accept_data.set_abort_receiver(ld->abort_receiver);
                        }
                        else {
                            accept_data.mutable_accept()->CopyFrom(*ld->cross_shard_consensus.abort_consensus.accept_log.accept);
                            accept_data.set_is_committed(ld->cross_shard_consensus.abort_consensus.is_committed);
                            accept_data.set_abort_sender(ld->abort_sender);
                            accept_data.set_abort_receiver(ld->abort_receiver);
                        }
                    }
                    else continue;
                }
            }
            (*accept_log_map)[seqNum] = accept_data; 
        }

        return promise;
    }

    NewView createNewViewMessage(Ballot ballot_number, const vector<shared_ptr<Promise>>& promises_received) {
        NewView new_view;
        new_view.mutable_ballot_number()->set_term_number(ballot_number.term_no());
        new_view.mutable_ballot_number()->set_process_id(ballot_number.process_id());
        new_view.set_node(id_);
        // new_view.set_last_checkpointed_sequence_number(lastCheckpointedSequenceNumber_.load());
        new_view.set_last_checkpointed_sequence_number(0);
        int max_seq_num = sequenceNumber_.load();

        for (const auto& it : promises_received) {
            if (it->last_checkpointed_sequence_number()>new_view.last_checkpointed_sequence_number()) new_view.set_last_checkpointed_sequence_number(it->last_checkpointed_sequence_number());
            if (!it->accept_log().empty()) {
                for (const auto& kv : it->accept_log()) max_seq_num = max(max_seq_num, kv.first);
            }
        }

        if (new_view.last_checkpointed_sequence_number()>lastCheckpointedSequenceNumber_.load()) {
            //code to add later to bring the state, and sync
        }

        auto* accept_log_map = new_view.mutable_accept_log();
        for (int seqNum = new_view.last_checkpointed_sequence_number() + 1; seqNum<=max_seq_num; seqNum++) {
            AcceptData accept_data;
            bool found = false;
            Ballot ballotNo;

            shared_ptr<LogData> ld = nullptr;
            //logger_.log(logLevel::MSG_IN, "[RPC: createNewViewMessage] - seqNUm - "+ to_string(seqNum) + "| Trying to acquire lock for sequenceLogMx_.");
            {
                lock_guard<mutex> lk(sequenceLogMx_);
                //logger_.log(logLevel::MSG_IN, "[RPC: createNewViewMessage] - seqNUm - "+ to_string(seqNum) + "| Acquired lock for sequenceLogMx_.");
                auto it = sequenceLog_.find(seqNum);
                if (it!=sequenceLog_.end()) {
                    ld = it->second;
                }
            }
            //logger_.log(logLevel::MSG_IN, "[RPC: createNewViewMessage] - seqNUm - "+ to_string(seqNum) + "| Released lock for sequenceLogMx_.");

            if (ld!=nullptr) {
                lock_guard<mutex> lk(ld->mtx);
                if (ld->is_intra_shard) {
                    if (ld->intra_shard_consensus.accept_log.accept!=nullptr) {
                        accept_data.mutable_accept()->CopyFrom(*ld->intra_shard_consensus.accept_log.accept);
                        accept_data.set_is_committed(ld->intra_shard_consensus.is_committed);
                        accept_data.set_abort_sender(ld->abort_sender);
                        accept_data.set_abort_receiver(ld->abort_receiver);
                        ballotNo = ld->ballot_number;
                        found = true;
                    }
                }
                else {
                    if (ld->cross_shard_consensus.stage=="PREPARE") {
                        if (ld->cross_shard_consensus.prepare_consensus.accept_log.accept!=nullptr) {
                            accept_data.mutable_accept()->CopyFrom(*ld->cross_shard_consensus.prepare_consensus.accept_log.accept);
                            accept_data.set_is_committed(ld->cross_shard_consensus.prepare_consensus.is_committed);
                            accept_data.set_abort_sender(ld->abort_sender);
                            accept_data.set_abort_receiver(ld->abort_receiver);
                            ballotNo = ld->ballot_number;
                            found = true;
                        }
                    }
                    else if (ld->cross_shard_consensus.stage=="COMMIT") {
                        if (ld->cross_shard_consensus.commit_consensus.accept_log.accept==nullptr) {
                            if (ld->cross_shard_consensus.prepare_consensus.accept_log.accept!=nullptr) {
                                accept_data.mutable_accept()->CopyFrom(*ld->cross_shard_consensus.prepare_consensus.accept_log.accept);
                                accept_data.set_is_committed(ld->cross_shard_consensus.prepare_consensus.is_committed);
                                accept_data.set_abort_sender(ld->abort_sender);
                                accept_data.set_abort_receiver(ld->abort_receiver);
                                ballotNo = ld->ballot_number;
                                found = true;
                            }
                        }
                        else {
                            accept_data.mutable_accept()->CopyFrom(*ld->cross_shard_consensus.commit_consensus.accept_log.accept);
                            accept_data.set_is_committed(ld->cross_shard_consensus.commit_consensus.is_committed);
                            accept_data.set_abort_sender(ld->abort_sender);
                            accept_data.set_abort_receiver(ld->abort_receiver);
                            ballotNo = ld->ballot_number;
                            found = true;
                        }
                    }
                    else if (ld->cross_shard_consensus.stage=="ABORT") {
                        if (ld->cross_shard_consensus.abort_consensus.accept_log.accept==nullptr) {
                            if (ld->cross_shard_consensus.prepare_consensus.accept_log.accept!=nullptr) {
                                accept_data.mutable_accept()->CopyFrom(*ld->cross_shard_consensus.prepare_consensus.accept_log.accept);
                                accept_data.set_is_committed(ld->cross_shard_consensus.prepare_consensus.is_committed);
                                accept_data.set_abort_sender(ld->abort_sender);
                                accept_data.set_abort_receiver(ld->abort_receiver);
                                ballotNo = ld->ballot_number;
                                found = true;
                            }
                        }
                        else {
                            accept_data.mutable_accept()->CopyFrom(*ld->cross_shard_consensus.abort_consensus.accept_log.accept);
                            accept_data.set_is_committed(ld->cross_shard_consensus.abort_consensus.is_committed);
                            accept_data.set_abort_sender(ld->abort_sender);
                            accept_data.set_abort_receiver(ld->abort_receiver);
                            ballotNo = ld->ballot_number;
                            found = true;
                        }
                    }
                }
            }

            for (const auto& promise: promises_received) {
                const auto& al = promise->accept_log();
                AcceptData ad;
                auto it = al.find(seqNum);
                if (it!=al.end()) {
                    ad = it->second;
                    Ballot b(ad.accept().ballot_number().term_number(), ad.accept().ballot_number().process_id());
                    if (b>ballotNo) {
                        accept_data = ad;
                        ballotNo = b;
                        found = true;
                    }
                    else if (b==ballotNo) {
                        if (accept_data.accept().phase() != ad.accept().phase()) {
                            if (accept_data.accept().phase()==PREPARE_CROSS_SHARD && 
                            (ad.accept().phase()==COMMIT_CROSS_SHARD || ad.accept().phase()==ABORT_CROSS_SHARD)) {
                                accept_data = ad;
                                ballotNo = b;
                                found = true;
                            }
                        }
                    }
                }
            }

            if (found) {
                accept_data.mutable_accept()->mutable_ballot_number()->CopyFrom(new_view.ballot_number());
            }
            else {
                accept_data.mutable_accept()->set_node(id_);
                accept_data.mutable_accept()->mutable_ballot_number()->CopyFrom(new_view.ballot_number());
                accept_data.mutable_accept()->set_sequence_number(seqNum);
                accept_data.mutable_accept()->set_is_no_op(true);
                accept_data.mutable_accept()->set_phase(INTRA_SHARD);
                accept_data.set_is_committed(false);
                accept_data.set_abort_sender(ld->abort_sender);
                accept_data.set_abort_receiver(ld->abort_receiver);
            }

            (*accept_log_map)[seqNum] = accept_data;
        }

        int old_val = sequenceNumber_.load();
        while (true) {
            int desired = max(old_val, max_seq_num);
            if (sequenceNumber_.compare_exchange_weak(old_val, desired)) {
                //logger_.log(logLevel::DEBUG, "[Func: createNewViewMessage] STATE - sequenceNumber_ updated to " + to_string(desired));
                break;
            }
        }
        return new_view;
    }
    
    void broadcastNewView(const NewView& new_view)
    {
        //logger_.log(logLevel::INFO, "[Func: broadcastNewView] ENTER");
        newViewMessageList_.push_back(new_view.DebugString());
        for (auto &node_id : clusters_[clusterId_].node_ids)
        {
            if (node_id == id_) continue;
            auto* call = new AsyncNodeCall;
            call->response_reader = nodes_[node_id].nodeStub->AsyncSendNewView(&call->context, new_view, &cq_);
            call->response_reader->Finish(&call->reply, &call->status, (void*)call);
        }
        //logger_.log(logLevel::INFO, "[Func: broadcastNewView] EXIT - New View dispatched to all peers.");
    }

    void performUndo(const int& seqNum, const string& request_digest) {
        WalResult rows;
        bool ok = dbAccess_.retrieve_wal_logs(seqNum, rows);

        if (ok) {
            for (auto& row : rows) {
                if (row["type"]=="DATA_UPDATE") {
                    int datapoint = stoi(row["datapoint"]);
                    int value = stoi(row["old_value"]);
                    dbAccess_.write_datapoint(datapoint, value);
                }
            }
            dbAccess_.delete_wal_log(seqNum);
        }
        
    }
    
    bool isTnTimerRunning() {
        lock_guard<mutex> lk(tnTimerMx_);
        //logger_.log(logLevel::INFO, "[Func: isTnTimerRunning] Checking if timer is running.");
        return tnTimer_.is_running();
    }

    void startTnTimer() {
        lock_guard<mutex> lk(tnTimerMx_);
        if (!tnTimer_.is_running()) {
            logger_.log(logLevel::DEBUG, "[Func: startTnTimer] Timer not running -> starting Tn.");
            tnTimer_.start(milliseconds(timeoutMs_.load()), [this]() {
                this->handleNodeTimerExpiry();
            });
            return;
        }
        //logger_.log(logLevel::DEBUG, "[Func: startTnTimer] Timer already running.");
    }

    void stopTnTimer() {
        if (dbAccess_.any_lock_exists()) {
            logger_.log(logLevel::INFO, "[Func: stopTnTimer] EXIT - pending locks, hence not stopping the timer, instead calling resetTnTimer().");
            resetTnTimer();
            return;
        }
        lock_guard<mutex> lk(tnTimerMx_);
        
        if (tnTimer_.is_running()) {
            logger_.log(logLevel::INFO, "[Func: stopTnTimer] EXIT - No pending locks and timer is running, hence stopping the timer.");
            tnTimer_.stop();
        }
        //logger_.log(logLevel::INFO, "[Func: stopTnTimer] EXIT - timer is not running, hence can't stop the timer.");
    }

    void resetTnTimer() {
        lock_guard<mutex> lk(tnTimerMx_);
        if (tnTimer_.is_running()) {
            logger_.log(logLevel::INFO, "[Func: resetTnTimer] EXIT - timer is running, hence re-starting the timer.");
            tnTimer_.reset();
            return;
        } 
        //logger_.log(logLevel::INFO, "[Func: resetTnTimer] EXIT - timer is not running, hence can't re-start the timer.");
    }

};

int main(int argc, char *argv[])
{
    struct sigaction sa{};
    sa.sa_handler = crash_handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = SA_RESETHAND;
    sigaction(SIGSEGV, &sa, nullptr);
    sigaction(SIGABRT, &sa, nullptr);
    string id, clusterId, dbFile;
    int port = -1;

    for (int i = 1; i < argc; i++)
    {
        string arg = argv[i];
        if (arg == "--id" && i + 1 < argc)
        {
            id = argv[++i];
        }
        else if (arg == "--dbFile" && i + 1 < argc)
        {
            dbFile = argv[++i];
        }
        else if (arg == "--port" && i + 1 < argc)
        {
            port = stoi(argv[++i]);
        }
        else if (arg == "--cluster" && i + 1 < argc)
        {
            clusterId = argv[++i];
        }
    }

    if (id.empty() || dbFile.empty() || clusterId.empty())
    {
        cerr << "Usage: ./orchestrator --id <id> --port <port> --cluster <cluster> --dbFile <file>\n";
        return 1;
    }

    MainNode node(id, port, clusterId, dbFile, "node_"+id+".txt");
    node.run();
    return 0;
}
