#include<iostream>
#include<cppkafka/cppkafka.h>
#include<string>
#include<queue>
#include<atomic>
#include<thread>
#include <condition_variable>
#include<mutex>
using namespace std;
using namespace cppkafka;


class logProducer{
private:
    atomic<bool> stop_=false;
    queue<string> msgs_;
    atomic<int> max_;
    mutex mtx_;
    condition_variable cond_;
    string topic_;
    Configuration config_;
    Producer producer_;
    thread worker_;
public:
    logProducer(const logProducer&) = delete;
    logProducer& operator=(const logProducer&) = delete;

    static logProducer& getinstance()
    {
        static logProducer instance;  // 局部静态变量，线程安全（C++11+）
        return instance;
    }

    logProducer():max_(5000),topic_("log"), \
    config_({{"metadata.broker.list","zyt:9092"}}),producer_(config_)
    {
        worker_=std::thread(&logProducer::worker,this);
    }   

    void push(const string& msg)
    {
        unique_lock<mutex> lock(mtx_);
        cond_.wait(lock,[this]{return msgs_.size()<max_ || stop_;});
        if(stop_)return;
        msgs_.push(msg);
        cond_.notify_one();
    }
    void stop()
    {
        stop_ = true;
        cond_.notify_one();
        if (worker_.joinable()) {
            worker_.join();
        }
    }
private:
    void worker(){
        while(!stop_||!msgs_.empty())
        {
            string msg;
            unique_lock<mutex> lock(mtx_);
            {
                cond_.wait(lock,[this]{return !msgs_.empty()||stop_;});
                if(stop_&&msgs_.empty())break;
                msg=move(msgs_.front());
                msgs_.pop();
            }
            process(msg);
        }
    }
    void process(const string& msg)
    {
        MessageBuilder builder(topic_);
        builder.payload(msg);
        producer_.produce(builder);
    }
};
#define logger logProducer