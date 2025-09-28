#pragma once
#include"Orderevent.h"
#include<map>
using namespace std;
using namespace cppkafka;
using namespace Json;

class PaymentResultEvent : public OrderEvent {
private:
    bool success_;
    string payment_id_;
    string payment_method_;
    string message_;
    
public:
    PaymentResultEvent(const string& order_id, bool success, 
                      const string& payment_id, const string& payment_method, const string& message)
        : OrderEvent(order_id, "PAYMENT_RESULT", "payment-service"),
          success_(success), payment_id_(payment_id), payment_method_(payment_method), message_(message) {}
    
    PaymentResultEvent(const Json::Value& json)
        : OrderEvent(json["order_id"].asString(), "PAYMENT_RESULT", "payment-service") {
        success_ = json["success"].asBool();
        payment_id_ = json["payment_id"].asString();
        payment_method_ = json["payment_method"].asString();
        message_ = json["message"].asString();
    }
    
    Json::Value toJson() const override {
        Json::Value json = OrderEvent::toJson();
        json["success"] = success_;
        json["payment_id"] = payment_id_;
        json["payment_method"] = payment_method_;
        json["message"] = message_;
        return json;
    }
    
    bool isSuccess() const { return success_; }
};