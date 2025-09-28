#pragma once
#include"Orderevent.h"
using namespace std;
using namespace cppkafka;
using namespace Json;

class OrderCreatedEvent : public OrderEvent {
private:
    string user_id_;//购买者
    vector<pair<string, int>> items_;//商品清单
    double total_amount_;//总金额
public:
    OrderCreatedEvent(const string& order_id, const string& user_id, 
                     const vector<pair<string, int>>& items, double total_amount)
        : OrderEvent(order_id, "ORDER_CREATED", "order-service"),
          user_id_(user_id), items_(items), total_amount_(total_amount) {}

    OrderCreatedEvent(const Json::Value& json) 
        : OrderEvent(json["order_id"].asString(), "ORDER_CREATED", "order-service") {
        user_id_ = json["user_id"].asString();
        total_amount_ = json["total_amount"].asDouble();
        
        // 解析items数组
        const Json::Value& items_json = json["items"];
        for (const auto& item_json : items_json) {
            items_.push_back({
                item_json["product_id"].asString(),
                item_json["quantity"].asInt()
            });
        }
    }

    Value toJson() const override {
        Value json = OrderEvent::toJson();
        json["user_id"] = user_id_;
        json["total_amount"] = total_amount_;
        
        // 构建items数组
        Value items_json(arrayValue);
        for (const auto& [product_id, quantity] : items_) {
            Value item_json;
            item_json["product_id"] = product_id;
            item_json["quantity"] = quantity;
            items_json.append(item_json);
        }
        json["items"] = items_json;
        
        return json;
    }
    
    const vector<pair<string, int>>& getItems() const { return items_; }
    double getTotalAmount() const { return total_amount_; }
    string getUserId() const { return user_id_; }
};