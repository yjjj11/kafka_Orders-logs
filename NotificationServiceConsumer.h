#pragma once
#include"Orderevent.h"
#include<map>
using namespace std;
using namespace cppkafka;


class NotificationServiceConsumer {
private:
    Configuration config_;
    Consumer consumer_;
    atomic<bool> running_{false};
    
    atomic<long> notifications_sent_{0};
    
public:
    NotificationServiceConsumer(const string& brokers, const string& group_id, const string& topic)
        : config_({{"metadata.broker.list", brokers},
                   {"group.id", group_id},
                   {"auto.offset.reset", "earliest"},
                   {"enable.auto.commit", "false"}})
        , consumer_(config_) {
        
        consumer_.subscribe({topic});
    }
    
    void start() {
        running_ = true;
        cout << "通知服务启动" << endl;
        
        while (running_) {
            Message msg = consumer_.poll(chrono::milliseconds(100));
            
            if (!msg) continue;
            
            if (msg.get_error()) {
                if (!msg.is_eof()) {
                    cerr << "通知服务消息错误: " << msg.get_error() << endl;
                }
                continue;
            }
            
            processPaymentResult(msg);
        }
    }
    
    void stop() {
        running_ = false;
        cout << "通知服务停止，总共发送通知: " << notifications_sent_ << endl;
    }
    
private:
    void processPaymentResult(const Message& msg) {
        string payload = msg.get_payload();
        
        try {
            Json::Value event_json;
            Json::CharReaderBuilder reader;
            string errors;
            
            istringstream payload_stream(payload);
            if (!Json::parseFromStream(reader, payload_stream, &event_json, &errors)) {
                throw runtime_error("JSON解析失败: " + errors);
            }
            
            string event_type = event_json["event_type"].asString();
            
            if (event_type == "PAYMENT_RESULT") {
                string order_id = event_json["order_id"].asString();
                bool success = event_json["success"].asBool();
                string payment_method = event_json["payment_method"].asString();
                string message = event_json["message"].asString();
                
                sendNotification(order_id, success, payment_method, message);
            }
            
            consumer_.commit(msg);
            
        } catch (const exception& e) {
            cerr << "通知处理异常: " << e.what() << endl;
        }
    }
    
    void sendNotification(const string& order_id, bool success, 
                         const string& payment_method, const string& message) {
        // 模拟发送通知（邮件、短信、推送等）
        this_thread::sleep_for(chrono::milliseconds(50));
        
        string status = success ? "成功" : "失败";
        string notification_type = success ? "确认通知" : "失败通知";
        
        cout << " 发送" << notification_type << " - 订单: " << order_id 
             << ", 支付方式: " << payment_method 
             << ", 状态: " << status << endl;
        cout << "   消息: " << message << endl;
        
        notifications_sent_++;
    }
};