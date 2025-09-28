#pragma once
#include"Orderevent.h"
#include<map>
#include<string>
using namespace std;
using namespace cppkafka;
using namespace Json;

class InventoryServiceConsumer {
private:
    Configuration config_;
    Consumer consumer_;
    Producer inventory_producer_;
    atomic<bool> running_{false};
    string order_topic_;
    string inventory_topic_;
    
    atomic<long> total_processed_{0};
    atomic<long> successful_deductions_{0};
    atomic<long> failed_deductions_{0};
    
public:
    InventoryServiceConsumer(const string& brokers, const string& group_id,
                                    const string& order_topic, const string& inventory_topic)
        : config_({{"metadata.broker.list", brokers},
                   {"group.id", group_id},
                   {"auto.offset.reset", "earliest"},
                   {"enable.auto.commit", "false"}})
        , consumer_(config_)
        , inventory_producer_({{"metadata.broker.list", brokers},
                              {"acks", "all"}})
        , order_topic_(order_topic)
        , inventory_topic_(inventory_topic) {
    }
    
    void start() {
        running_ = true;
        cout << "增强库存服务启动，监听主题: " << order_topic_ << endl;
        
        consumer_.subscribe({order_topic_});
        
        while (running_) {
            Message msg = consumer_.poll(chrono::milliseconds(100));
            
            if (!msg) continue;
            
            if (msg.get_error()) {
                if (!msg.is_eof()) {
                    cerr << "库存服务消息错误: " << msg.get_error() << endl;
                }
                continue;
            }
            
            processOrderMessage(msg);
        }
    }
    
    void stop() {
        running_ = false;
        inventory_producer_.flush();
        
        cout << "\n库存服务统计:" << endl;
        cout << "总处理: " << total_processed_ << endl;
        cout << "成功扣减: " << successful_deductions_ << endl;
        cout << "失败扣减: " << failed_deductions_ << endl;
    }
    
private:
    void processOrderMessage(const Message& msg) {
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
            string order_id = event_json["order_id"].asString();
            
            if (event_type == "ORDER_CREATED") {
                cout << " 处理订单库存: " << order_id << endl;
                processInventoryDeduction(order_id, event_json);
            } else {
                cout << "跳过非订单创建事件: " << event_type << endl;
            }
            
            total_processed_++;
            consumer_.commit(msg);
            
        } catch (const exception& e) {
            cerr << "库存处理异常: " << e.what() << endl;
        }
    }
    
    void processInventoryDeduction(const string& order_id, const Json::Value& order_event) {
        bool deduction_success = false;
        string message;
        map<string, int> deducted_items;
        
        try {
            // 模拟库存检查
            if (checkInventory(order_event)) {
                // 模拟库存扣减
                deduction_success = deductInventory(order_event, deducted_items);
                message = deduction_success ? "库存扣减成功" : "库存扣减失败";
            } else {
                message = "库存不足";
            }
            
        } catch (const exception& e) {
            message = string("库存处理异常: ") + e.what();
        }
        
        // 发送库存扣减结果事件
        sendInventoryDeductionEvent(order_id, deduction_success, message, deducted_items);
        
        if (deduction_success) {
            successful_deductions_++;
            cout << " 库存扣减成功: " << order_id << endl;
        } else {
            failed_deductions_++;
            cout << " 库存扣减失败: " << order_id << " - " << message << endl;
        }
    }
    
    bool checkInventory(const Json::Value& order_event) {
        // 模拟库存检查逻辑
        this_thread::sleep_for(chrono::milliseconds(50 + rand() % 100));
        
        // 90%的情况下有库存
        return (rand() % 100 < 90);
    }
    
    bool deductInventory(const Json::Value& order_event, map<string, int>& deducted_items) {
        // 模拟库存扣减逻辑
        this_thread::sleep_for(chrono::milliseconds(100 + rand() % 200));
        
        // 模拟扣减项目
        const Json::Value& items = order_event["items"];
        for (const auto& item : items) {
            string product_id = item["product_id"].asString();
            int quantity = item["quantity"].asInt();
            deducted_items[product_id] = quantity;
        }
        
        // 95%的扣减成功率
        if (rand() % 100 < 95) {
            return true;
        }
        
        // 模拟特定失败
        if (rand() % 20 == 0) {
            throw runtime_error("数据库连接失败");
        }
        
        return false;
    }
    
    void sendInventoryDeductionEvent(const string& order_id, bool success, 
                                    const string& message, const map<string, int>& deducted_items) {
        InventoryDeductedEvent event(order_id, success, message, deducted_items);
        
        MessageBuilder builder(inventory_topic_);
        string payload=event.serialize();
        string anser=success ? "true" : "false";
        builder.key(order_id)
               .payload(payload)
               .header(Header("event_type", Buffer("INVENTORY_DEDUCTED")))
               .header(Header("source", Buffer("inventory-service")))
               .header(Header("success", Buffer(anser)));
        
        try {
            inventory_producer_.produce(builder);
            inventory_producer_.poll(chrono::milliseconds(0));
            cout << "库存扣减事件已发送: " << order_id << endl;
        } catch (const exception& e) {
            cerr << "发送库存扣减事件失败: " << e.what() << endl;
        }
    }
};