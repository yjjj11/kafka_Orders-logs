#include"CompleteOrderSystem.h"

// 主程序入口
int main() {
    try {
        CompleteOrderSystem system("zyt:9092");
        
        // 启动系统
        system.start();
        system.printSystemStatus();
        
        // 模拟订单工作流
        system.simulateOrderWorkflow(10);
        
        // 保持系统运行一段时间
        cout << "系统运行中，按Ctrl+C停止..." << endl;
        this_thread::sleep_for(chrono::seconds(30));
        
        // 停止系统
        system.stop();
        
    } catch (const exception& e) {
        cerr << "系统运行失败: " << e.what() << endl;
        return 1;
    }
    
    return 0;
}