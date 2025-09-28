#pragma once
#include <cppkafka/cppkafka.h>
#include <jsoncpp/json/json.h>
#include <iostream>
#include <sstream>
#include <iomanip>
#include"logConsumer.h"
#include"logProducer.h"
using namespace std;
using namespace cppkafka;
using namespace Json;

class OrderCreatedEvent;
class PaymentResultEvent;
class InventoryDeductedEvent;

class OrderEvent{
private:
    string event_id_;
    string order_id_;
    string event_type_;
    string timestamp_;
    string source_service_;
public:
    OrderEvent(const string& order_id, const string& event_type, const string& source) 
        : order_id_(order_id), event_type_(event_type), source_service_(source) {
        event_id_ = generateEventId();
        timestamp_ = getCurrentTimestamp();
    }
    string generateEventId()
    {
        auto now=chrono::system_clock::now();
        auto duration=chrono::duration_cast<chrono::milliseconds>(now.time_since_epoch());
        string event_id="evt_"+to_string(duration.count())+"_"+to_string(rand()%100);
        return event_id;
    }
    string getCurrentTimestamp()
    {
        auto now=chrono::system_clock::now();
        auto time=chrono::system_clock::to_time_t(now);
        stringstream ss;
        ss<<put_time(localtime(&time),"%Y-%m-%d %H:%M:%S");
        return ss.str();
    }

    //如何将基础信息转化为json格式
    virtual Value toJson() const {
        Value json;
        json["event_id"] = event_id_;
        json["order_id"] = order_id_;
        json["event_type"] = event_type_;
        json["timestamp"] = timestamp_;
        json["source_service"] = source_service_;
        return json;
    }

    //怎么将json格式的基础信息转化为流形式发送出去
    virtual string serialize() const{
        Value json=toJson();
        StreamWriterBuilder writer;
        writer["indentation"] = "";
        return writeString(writer,json);
    }//{"id":1001,"name":"test"}类似于

    static OrderEvent* deserialize(const string& json_str);
    string getEventType() const { return event_type_; }
    string getOrderId() const { return order_id_; }

    virtual ~OrderEvent() = default;
};

#include "OrderCreatedEvent.h"
#include "PaymentResultEvent.h"
#include "InventoryDeductedEvent.h"
OrderEvent* OrderEvent::deserialize(const string& json_str)
    {
        Value json;
        CharReaderBuilder reader;
        string error;
        istringstream stream(json_str);//先转换为流的形式
        if(!parseFromStream(reader,stream,&json,&error))
            throw runtime_error("Json解析失败: "+ error);
        
        string event_type = json["event_type"].asString();
        string order_id = json["order_id"].asString();
       

        if (event_type == "ORDER_CREATED") {
            return new OrderCreatedEvent(json);
        } else if (event_type == "INVENTORY_DEDUCTED") {
            return new InventoryDeductedEvent(json);
        } else if (event_type == "PAYMENT_RESULT") {
            return new PaymentResultEvent(json);
        } else {
            throw runtime_error("未知的事件类型: " + event_type);
        }
    }