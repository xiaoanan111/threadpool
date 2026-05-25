#ifndef THREADPOOL_H
#define	THREADPOOL_H

#include<vector>
#include<queue>
#include<memory>
#include<any>
#include<semaphore>
#include<functional>
#include<future>
#include<thread>
#include<iostream>
#include<atomic>
#include<mutex>
#include<unordered_map>
#include<condition_variable>
 
const int TASK_MAX_THRESHHOLD = 2; //INT64_MAX;

//线程池支持的模式，枚举类。
enum  class PoolMode
{
	MODE_FIX,
	MODE_CACHED,
};

//线程类型
class Thread
{
public:
	//线程函数对象类型
	using ThreadFunc = std::function<void(int)>;
	//构造
	Thread(ThreadFunc func)
		:func_(func)
		, threadid_(generateId_++)
	{}
	//析构
	~Thread() = default;
	//启动线程
	void start()
	{
		std::thread t(func_, threadid_);
		t.detach();
	}

	//获取线程id
	int getId() const
	{
		return threadid_;
	}
private:
	ThreadFunc func_;
	static int generateId_;		//静态的成员变量需要在类外初始化
	int threadid_;
};
int Thread::generateId_ = 0;


//线程池类型
class ThreadPool
{
public:
	ThreadPool()
		:initThreadSize_(0)
		, taskSize_(0)
		, taskQueMaxThreshHold_(TASK_MAX_THRESHHOLD)
		, poolmode_(PoolMode::MODE_FIX)
		, isPoolRunning_(false)
	{}
	~ThreadPool()
	{
		isPoolRunning_ = false;

		std::unique_lock<std::mutex>lock(taskQueMtx_);
		notEmpty_.notify_all();
		exitCond_.wait(lock, [&]()->bool {return threads_.size() == 0; });
	}

	//设置线程池模式
	void setMode(PoolMode mode)
	{
		if (!isPoolRunning_)
			return;
		poolmode_ = mode;
	}

	//设置taskQue的阈值
	void setTaskQueMaxThreshHold(int threshhold)
	{
		if (!isPoolRunning_)
			return;
		taskQueMaxThreshHold_ = threshhold;
	}

	//给线程池池提交任务
	//使用可变参模板 ，使其可以接收容易类型的函数和参数
	template<typename Func, typename... Args> 
	auto submitTask(Func&& func, Args&&... args) -> std::future<decltype(func(args...))>
	{
		//打包任务放入任务队列
		using RType = decltype(func(args...));
		auto task = std::make_shared<std::packaged_task<RType()>>(
			std::bind(std::forward<Func>(func), std::forward<Args>(args)...));
			//std::forward<func>)来保证类型的完美转发
		std::future<RType> res = task->get_future();

		std::unique_lock<std::mutex>lock(taskQueMtx_);
		if (!notFull_.wait_for(lock, std::chrono::seconds(1)
			, [&]()->bool {return taskQue_.size() < taskQueMaxThreshHold_; }))
		{
			std::cerr << "task queue is full,submit task fail." << std::endl;
			auto task = std::make_shared<std::packaged_task<RType()>>
				([]()->RType {return RType(); });
			(*task)();
			return task->get_future();
		}
		taskQue_.emplace([task]() {(*task)();});
		taskSize_++;

		notEmpty_.notify_all();

		//返回任务result对象
		return res;
	}

	//开启线程池
	void start(int initThreadSize = std::thread::hardware_concurrency())
	{
		isPoolRunning_ = true;
		initThreadSize_ = initThreadSize;

		for (int i = 0; i < initThreadSize_; i++)
		{
			auto ptr = std::make_unique<Thread>(std::bind(&ThreadPool::threadFunc, this, std::placeholders::_1));
			int threadId = ptr->getId();
			threads_.emplace(threadId, std::move(ptr));
		}
		for (int i = 0; i < initThreadSize_; i++)
		{
			threads_[i]->start();
		}
	}
	

	//禁止对线程池对象的拷贝与赋值
	ThreadPool(const ThreadPool&) = delete;
	ThreadPool& operator=(const ThreadPool&) = delete;

private:
	//定义线程函数
	void threadFunc(int threadid)
	{
		for (;;)
		{
			Task task;
			{
				std::unique_lock<std::mutex> lock(taskQueMtx_);
				std::cout << "tid: " << std::this_thread::get_id()
					<< "尝试获取任务..." << std::endl;
				while (!taskQue_.size())
				{
					if (!isPoolRunning_)
					{
						threads_.erase(threadid);

						std::cout << "threadid: " << std::this_thread::get_id() << "exit!"
							<< std::endl;
						exitCond_.notify_all();
						return;
					}
					notEmpty_.wait(lock);
				}
				std::cout << "tid: " << std::this_thread::get_id()
					<< "获取任务成功..." << std::endl;
				task = taskQue_.front();
				taskQue_.pop();
				taskSize_--;
				notFull_.notify_all();		
				if (taskQue_.size() > 0)
				{
					notEmpty_.notify_all();		
				}
			}
			if (task != NULL)
			{
				task();
			}
		}
	}

private:
	std::unordered_map<int, std::unique_ptr<Thread>> threads_;		//线程ID

	int initThreadSize_;			//初始线程数量

	//任务队列
	//由于其实Task是一个函数对象
	using Task = std::function<void()>;
	std::queue<Task> taskQue_;

	std::atomic_int taskSize_;			//任务数量，因为生产者和消费者对会访问该区域，需要用原子操作保持该区域的原子操作
	int taskQueMaxThreshHold_ ;			//任务队列任务数量阈值

	std::mutex taskQueMtx_;		//互斥锁，保证任务队列的线程安全
	std::condition_variable notFull_;		//条件变量，表示taskQue不满，保障线程通信
	std::condition_variable notEmpty_;
	std::condition_variable exitCond_;		//等待线程资源全部回收

	PoolMode poolmode_;		//当前线程池的工作模式
	std::atomic_bool isPoolRunning_;		//当前线程池启动状态

};
#endif