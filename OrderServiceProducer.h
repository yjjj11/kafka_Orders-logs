#pragma once
#include"Orderevent.h"
using namespace std;
using namespace cppkafka;
using namespace Json;


class OrderServiceProducer {
private:
    Configuration config_;
    Producer producer_;
    string topic_;
    atomic<long> total_sent_{0};
    atomic<long> total_failed_{0};
    
public:
    OrderServiceProducer(const string& brokers, const string& topic) 
        : config_({{"metadata.broker.list", brokers},
                   {"acks", "all"},
                   {"retries", 3},
                   {"enable.idempotence", "true"},
                   {"max.in.flight.requests.per.connection", 1},
                   {"compression.type", "snappy"}})
        , producer_(config_), topic_(topic) {
    }
    
    bool sendOrderEvent(const OrderEvent& event) {
        MessageBuilder builder(topic_);
        
        string payload = event.serialize();
        string orderid=event.getOrderId();
        string type=event.getEventType();
        builder.key(orderid)
               .payload(payload)
               .header(Header("event_type", Buffer(type)))
               .header(Header("source", Buffer("order-service")))
               .header(Header("version", Buffer("1.0")));
        
        try {
            producer_.produce(builder);
            total_sent_++;
            
            if (total_sent_ % 10 == 0) {
                producer_.poll(chrono::milliseconds(100));
            }
            
            return true;
            
        } catch (const exception& e) {
            total_failed_++;
            cerr << "发送订单事件失败: " << e.what() << endl;
            return false;
        }
    }
    
    void flush() {
        producer_.flush();
    }
    
    void printStats() {
        cout << "订单服务统计 - 发送: " << total_sent_ 
             << ", 失败: " << total_failed_ << endl;
    }
};

class OrderService {
private:
    OrderServiceProducer producer_;
    atomic<long> order_counter_{0};
    
public:
    OrderService(const string& brokers, const string& topic) 
        : producer_(brokers, topic) {}
    
    string createOrder(const string& user_id, const vector<pair<string, int>>& items, double total_amount) {
        string order_id = generateOrderId();
        
        OrderCreatedEvent event(order_id, user_id, items, total_amount);
        
        // 验证序列化/反序列化
        string serialized = event.serialize();
        cout << "序列化事件: " << serialized << endl;
        
        // 测试反序列化
        try {
            unique_ptr<OrderEvent> deserialized_event(OrderEvent::deserialize(serialized));
            cout << "反序列化成功，事件类型: " << deserialized_event->getEventType() << endl;
        } catch (const exception& e) {
            cerr << "反序列化测试失败: " << e.what() << endl;
        }
        
        if (producer_.sendOrderEvent(event)) {
            cout << " 订单创建成功: " << order_id << endl;
            return order_id;
        } else {
            cerr << " 订单创建失败: " << order_id << endl;
            return "";
        }
    }
    
    void simulateOrderCreation(int count) {
        vector<string> user_ids = {"user_001", "user_002", "user_003", "user_004"};
        vector<vector<pair<string, int>>> sample_items = {
            {{"product_001", 2}, {"product_002", 1}},
            {{"product_003", 1}},
            {{"product_001", 1}, {"product_004", 3}},
            {{"product_002", 2}, {"product_005", 1}}
        };
        
        auto start = chrono::steady_clock::now();
        
        for (int i = 0; i < count; i++) {
            string user_id = user_ids[rand() % user_ids.size()];
            auto items = sample_items[rand() % sample_items.size()];
            double amount = 50.0 + (rand() % 5000) / 100.0;
            
            createOrder(user_id, items, amount);
            
            this_thread::sleep_for(chrono::milliseconds(100 + rand() % 400));
        }
        
        producer_.flush();
        
        auto end = chrono::steady_clock::now();
        auto duration = chrono::duration_cast<chrono::milliseconds>(end - start);
        
        cout << "订单模拟完成 - 数量: " << count 
             << ", 耗时: " << duration.count() << "ms" << endl;
        
        producer_.printStats();
    }
    
private:
    string generateOrderId() {
        order_counter_++;
        auto now = chrono::system_clock::now();
        auto ms = chrono::duration_cast<chrono::milliseconds>(now.time_since_epoch());
        return "order_" + to_string(ms.count()) + "_" + to_string(order_counter_);
    }
};