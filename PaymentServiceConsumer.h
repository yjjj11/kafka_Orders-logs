#pragma once
#include"Orderevent.h"
#include<map>
using namespace std;
using namespace cppkafka;
using namespace Json;

// 支付服务消费者
class PaymentServiceProducer{
private:
    Configuration config_;
    Consumer consumer_;
    Producer payment_producer_;
    atomic<bool> running_{false};
    string inventory_topic_;
    string payment_topic_;
    
    // 支付状态跟踪
    map<string, int> payment_attempts_; // order_id -> 尝试次数
    mutex payment_mutex_;
    
    // 统计
    atomic<long> total_processed_{0};
    atomic<long> successful_payments_{0};
    atomic<long> failed_payments_{0};
    
public:
    PaymentServiceProducer(const string& brokers, const string& group_id, 
                          const string& inventory_topic, const string& payment_topic)
        : config_({{"metadata.broker.list", brokers},
                   {"group.id", group_id},
                   {"auto.offset.reset", "earliest"},
                   {"enable.auto.commit", "false"}})
        , consumer_(config_)
        , payment_producer_({{"metadata.broker.list", brokers},
                            {"acks", "all"}})
        , inventory_topic_(inventory_topic)
        , payment_topic_(payment_topic) {
        
        consumer_.set_assignment_callback([this](TopicPartitionList& partitions) {
            cout << "支付服务分配到 " << partitions.size() << " 个分区" << endl;
        });
    }
    
    void start() {
        running_ = true;
        cout << "支付服务启动，监听主题: " << inventory_topic_ << endl;
        
        consumer_.subscribe({inventory_topic_});
        
        while (running_) {
            Message msg = consumer_.poll(chrono::milliseconds(100));
            
            if (!msg) continue;
            
            if (msg.get_error()) {
                if (!msg.is_eof()) {
                    cerr << "支付服务消息错误: " << msg.get_error() << endl;
                }
                continue;
            }
            
            processInventoryMessage(msg);
        }
    }
    
    void stop() {
        running_ = false;
        cout << "\n支付服务统计:" << endl;
        cout << "总处理: " << total_processed_ << endl;
        cout << "成功支付: " << successful_payments_ << endl;
        cout << "失败支付: " << failed_payments_ << endl;
    }
    
private:
    void processInventoryMessage(const Message& msg) {
        string payload = msg.get_payload();
        
        try {
            // 解析库存事件
            Json::Value event_json;
            Json::CharReaderBuilder reader;
            string errors;
            
            istringstream payload_stream(payload);
            if (!Json::parseFromStream(reader, payload_stream, &event_json, &errors)) {
                throw runtime_error("JSON解析失败: " + errors);
            }
            
            string event_type = event_json["event_type"].asString();
            string order_id = event_json["order_id"].asString();
            
            // 只处理库存扣减成功的事件
            if (event_type == "INVENTORY_DEDUCTED") {
                bool inventory_success = event_json["success"].asBool();
                
                if (inventory_success) {
                    cout << " 开始支付处理订单: " << order_id << endl;
                    processPayment(order_id, event_json);
                } else {
                    cout << " 跳过支付处理（库存扣减失败）: " << order_id << endl;
                }
            } else {
                cout << "跳过非库存事件: " << event_type << endl;
            }
            
            total_processed_++;
            consumer_.commit(msg);
            
        } catch (const exception& e) {
            cerr << "支付处理异常: " << e.what() << endl;
        }
    }
    
    void processPayment(const string& order_id, const Json::Value& inventory_event) {
        lock_guard<mutex> lock(payment_mutex_);
        
        // 记录支付尝试次数
        payment_attempts_[order_id]++;
        int attempt = payment_attempts_[order_id];
        
        cout << "支付处理尝试 #" << attempt << " - 订单: " << order_id << endl;
        
        // 模拟支付处理
        bool payment_success = simulatePaymentProcessing(order_id);
        string payment_id = generatePaymentId();
        string payment_method = getRandomPaymentMethod();
        string message;
        
        if (payment_success) {
            successful_payments_++;
            message = "支付成功";
            cout << " 支付成功: " << order_id << " [" << payment_id << "]" << endl;
        } else {
            failed_payments_++;
            message = "支付失败";
            cout << " 支付失败: " << order_id << endl;
            
            // 如果尝试次数少于3次，可以重试
            if (attempt < 3) {
                cout << " 支付将重试: " << order_id << endl;
                // 在实际系统中，这里可能会重新发送支付请求或进入重试队列
            }
        }
        
        // 发送支付结果事件
        sendPaymentResultEvent(order_id, payment_success, payment_id, payment_method, message);
    }
    
    bool simulatePaymentProcessing(const string& order_id) {
        // 模拟支付处理时间
        this_thread::sleep_for(chrono::milliseconds(200 + rand() % 300));
        
        // 模拟支付结果（85%成功率）
        if (rand() % 100 < 85) {
            return true;
        }
        
        // 模拟特定失败场景
        if (rand() % 10 == 0) {
            throw runtime_error("支付网关连接超时");
        }
        
        return false;
    }
    
    string generatePaymentId() {
        auto now = chrono::system_clock::now();
        auto ms = chrono::duration_cast<chrono::milliseconds>(now.time_since_epoch());
        return "pay_" + to_string(ms.count()) + "_" + to_string(rand() % 1000);
    }
    
    string getRandomPaymentMethod() {
        vector<string> methods = {"credit_card", "debit_card", "paypal", "wechat_pay", "alipay"};
        return methods[rand() % methods.size()];
    }
    
    void sendPaymentResultEvent(const string& order_id, bool success, 
                               const string& payment_id, const string& payment_method, 
                               const string& message) {
        PaymentResultEvent event(order_id, success, payment_id, payment_method, message);
        
        MessageBuilder builder(payment_topic_);
        string payload=event.serialize();
        builder.key(order_id)
               .payload(payload)
               .header(Header("event_type", Buffer("PAYMENT_RESULT")))
               .header(Header("source", Buffer("payment-service")))
               .header(Header("payment_id", Buffer(payment_id)));
        
        try {
            payment_producer_.produce(builder);
            payment_producer_.poll(chrono::milliseconds(0));
            cout << "支付结果事件已发送: " << order_id << endl;
        } catch (const exception& e) {
            cerr << "发送支付结果事件失败: " << e.what() << endl;
        }
    }
};