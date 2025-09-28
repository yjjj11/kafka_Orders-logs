#pragma once
#include"InventoryServiceConsumer.h"
#include"NotificationServiceConsumer.h"
#include"PaymentServiceConsumer.h"
#include"OrderServiceProducer.h"
class CompleteOrderSystem {
private:
    string brokers_;
    string order_topic_;
    string inventory_topic_;
    string payment_topic_;
    
    OrderService* order_service_;
    InventoryServiceConsumer* inventory_service_;
    PaymentServiceProducer* payment_service_;
    NotificationServiceConsumer* notification_service_;
    
    vector<thread> service_threads_;
    atomic<bool> system_running_{false};
    logger* log_=&logProducer::getinstance();
    logConsumer* logconsumer_=&logConsumer::getinstance();
    thread log_in_;
public:
    CompleteOrderSystem(const string& brokers) 
        : brokers_(brokers)
        , order_topic_("order_events")
        , inventory_topic_("inventory_events") 
        , payment_topic_("payment_events") {
            log_in_=std::thread([this](){logconsumer_->start();});
    }
    
    ~CompleteOrderSystem() {
        stop();
        log_->stop();
        logconsumer_->stop();
        if(log_in_.joinable())log_in_.join();
        delete order_service_;
        delete inventory_service_;
        delete payment_service_;
        delete notification_service_;
    }
    
    void start() {
        if (system_running_) return;
        
        system_running_ = true;
        cout << "=== 完整订单系统启动 ===" << endl;
        log_->push("=== 完整订单系统启动 ===\n");
        // 初始化服务
        order_service_ = new OrderService(brokers_, order_topic_);
        inventory_service_ = new InventoryServiceConsumer(brokers_, "inventory-group", order_topic_, inventory_topic_);
        payment_service_ = new PaymentServiceProducer(brokers_, "payment-group", inventory_topic_, payment_topic_);
        notification_service_ = new NotificationServiceConsumer(brokers_, "notification-group", payment_topic_);
        
        // 启动服务线程
        service_threads_.emplace_back([this]() { inventory_service_->start(); });
        service_threads_.emplace_back([this]() { payment_service_->start(); });
        service_threads_.emplace_back([this]() { notification_service_->start(); });
        
        // 等待服务启动
        this_thread::sleep_for(chrono::seconds(2));
        
        cout << "所有服务已启动" << endl;
        log_->push("所有服务已启动\n");
    }
    
    void stop() {
        if (!system_running_) return;
        
        system_running_ = false;
        cout << "=== 停止订单系统 ===" << endl;
        log_->push("=== 停止订单系统 ===\n");
        // 停止服务
        if (inventory_service_) inventory_service_->stop();
        if (payment_service_) payment_service_->stop();
        if (notification_service_) notification_service_->stop();
        
        // 等待线程结束
        for (auto& thread : service_threads_) {
            if (thread.joinable()) {
                thread.join();
            }
        }
        
        service_threads_.clear();
        cout << "订单系统已停止" << endl;
        log_->push("订单系统已停止\n");
    }
    
    void simulateOrderWorkflow(int order_count) {
        if (!system_running_) {
            cout << "请先启动系统" << endl;
            return;
        }
        
        cout << "\n=== 开始模拟订单工作流 ===" << endl;
        cout << "订单数量: " << order_count << endl;
        log_->push("\n=== 开始模拟订单工作流 ===\n");

        auto start_time = chrono::steady_clock::now();
        
        // 创建订单
        order_service_->simulateOrderCreation(order_count);
        
        // 等待所有事件处理完成
        cout << "等待事件处理完成..." << endl;
        log_->push("等待事件处理完成\n");
        this_thread::sleep_for(chrono::seconds(order_count / 2 + 5));
        
        auto end_time = chrono::steady_clock::now();
        auto duration = chrono::duration_cast<chrono::seconds>(end_time - start_time);
        
        cout << "订单工作流模拟完成，总耗时: " << duration.count() << "秒" << endl;
    }
    
    void printSystemStatus() {
        cout << "\n=== 系统状态报告 ===" << endl;
        cout << "订单主题: " << order_topic_ << endl;
        cout << "库存主题: " << inventory_topic_ << endl;
        cout << "支付主题: " << payment_topic_ << endl;
        cout << "系统运行: " << (system_running_ ? "是" : "否") << endl;
        cout << "==================" << endl;
    }
};