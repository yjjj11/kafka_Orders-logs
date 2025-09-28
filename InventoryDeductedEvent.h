#pragma once
#include"Orderevent.h"
#include<map>
using namespace std;
using namespace cppkafka;
using namespace Json;

class InventoryDeductedEvent : public OrderEvent {
private:
    bool success_;
    string message_;
    map<string,int> deducted_items_;

public:
    InventoryDeductedEvent(const string& order_id, bool success, 
                          const string& message, const map<string, int>& deducted_items)
        : OrderEvent(order_id, "INVENTORY_DEDUCTED", "inventory-service"),
          success_(success), message_(message), deducted_items_(deducted_items) {}

    InventoryDeductedEvent(const Json::Value& json)
        : OrderEvent(json["order_id"].asString(), "INVENTORY_DEDUCTED", "inventory-service") {
        success_ = json["success"].asBool();
        message_ = json["message"].asString();
        
        // 解析deducted_items对象
        const Json::Value& items_json = json["deducted_items"];
        for (const auto& product_id : items_json.getMemberNames()) {
            deducted_items_[product_id] = items_json[product_id].asInt();
        }
    }

    
    Json::Value toJson() const override {
        Json::Value json = OrderEvent::toJson();
        json["success"] = success_;
        json["message"] = message_;
        
        // 构建deducted_items对象
        Json::Value items_json;
        for (const auto& [product_id, quantity] : deducted_items_) {
            items_json[product_id] = quantity;
        }
        json["deducted_items"] = items_json;
        
        return json;
    }
    
    bool isSuccess() const { return success_; }
    const string& getMessage() const { return message_; }
};