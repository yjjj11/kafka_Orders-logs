#pragma once
#include<iostream>
#include<cppkafka/cppkafka.h>
#include<string>
#include<queue>
#include<atomic>
#include<thread>
#include <condition_variable>
#include<mutex>
#include<fstream>
using namespace std;
using namespace cppkafka;


class logConsumer{
private:
    string path_;
    atomic<bool> running_{false};
    Configuration config_;
    Consumer consumer_;
    ofstream logfile_;
public:
    logConsumer(const logConsumer&) = delete;
    logConsumer& operator=(const logConsumer&) = delete;
    static logConsumer& getinstance(){
        static logConsumer instance;
        return instance;
    }
    logConsumer() : path_("log.txt"),
        config_({{"metadata.broker.list", "zyt:9092"},
                 {"group.id", "log_consumer_group"},  // 添加消费者组ID
                 {"auto.offset.reset", "earliest"},   // 设置偏移量重置策略
                 {"enable.auto.commit", false}}),     // 手动提交偏移量
        consumer_(config_) {
        
    }
    ~logConsumer(){
        stop();
        if(logfile_.is_open())logfile_.close();
    }
    void stop(){
        running_=false;
    }
    bool start(){
        if (!logfile_.is_open()) {
            logfile_.open(path_,ios::app);
            if (logfile_.is_open())cout<<"成功打开日志文件log.txt\n";
            else {
                cerr << "无法打开日志文件: " << path_ << endl;
                return false;
            }
            
        }
        else cout<<"日志文件已经打开了\n";
        consumer_.subscribe({"log"});
        running_=true;
        while(running_)
        {
            Message msg=consumer_.poll(chrono::milliseconds(100));
            if(!msg)continue;
            if(msg.get_error())
            {
                if(msg.is_eof())continue;
                cout<<"日志消费发生了错误\n";
            }
            cout<<"\n\n\n\n\n"<<msg.get_payload()<<"\n\n\n\n\n\n";
            process(msg);
            consumer_.commit(msg);
        }
        return true;
    }
private:
    void process(Message& msg)
    {
        string payload=msg.get_payload();
        logfile_<<payload;
        logfile_.flush();

        // static int count = 0;
        //     if (++count % 100 == 0) {
        //         logfile_.flush();
        //     }
    }   
};
