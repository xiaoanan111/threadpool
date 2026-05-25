//#pragma once		//linux下不一定有用
//windows和linux下都可以使用的写法：

#ifndef THREADPOOL_H
#define	THREADPOOL_H

#include<vector>
#include<queue>
#include<memory>
#include<any>
#include<semaphore>
#include<functional>
#include<thread>
#include<iostream>
#include<atomic>
#include<mutex>
#include<unordered_map>
#include<condition_variable>



//手写any类型，可以接收容易数据类型
class Any
{
public:
	//默认构造和析构
	Any() = default;
	~Any() = default;
	//删除Any的左值构造和引用
	Any(const Any&) = delete;
	Any& operator=(const Any&) = delete;

	//保留右值构造和引用
	Any(Any&&) = default;
	Any& operator=(Any&&) = default;  
	

	template<typename T>
	Any(T data) :base_(std::make_unique<Derive<T>>(data))
	{}

	//将Any对象里的data数据提出来
	template<typename T>
	T cast_()	
	{
		//从base_中找到Derive对象，从里面提取出data
		//将基类指针--->派生类指针，需要使用到dynamic_cast强转(RTTI类型识别)
		Derive<T>* pd = dynamic_cast<Derive<T>*>(base_.get());
		if (pd == NULL)
		{
			throw "type is unmatch！";
		}
		return pd->data_;
	}
private:
	//基类类型
	class Base
	{
	public:
		virtual ~Base() = default;	//当通过基类指针指向派生类对象，基类析构需要定义成虚函数
									//如果不定义成虚函数，那么delete基类指针时只会调用基类的析构（如果派生类定义在heap上），而造成派生类的内存泄露
	};
	//派生类（使用模板）
	template<typename T>
	class Derive : public Base
	{
	public:
		Derive(T data) :data_(data) {}

		T data_;
	};

private:
	//基类指针，而基类指针可以指向派生类对象，
	std::unique_ptr<Base> base_;
};

//实现信号量semaphore
class Semaphore
{
public:
	Semaphore(int resLimit = 0) :resLimit_(resLimit) {}
	~Semaphore() = default;
	//获取一个信号量资源，pv操作中p操作,信号量-1
	void wait()
	{
		std::unique_lock<std::mutex> lock(mtx_);
		//等待信号量有资源，否则阻塞
		cond_.wait(lock, [&]() ->bool {return resLimit_ > 0; });
		resLimit_--;
	}
	//增加一个信号量资源，v操作，信号量+1
	void post()
	{
		std::unique_lock<std::mutex> lock(mtx_);
		resLimit_++;
		cond_.notify_all();
	}	
private:
	int resLimit_;
	std::mutex mtx_;
	std::condition_variable cond_;

};

class Task;
//实现Result类
class Result
{
public:
	Result(std::shared_ptr<Task> task, bool isValid = true);
	~Result() = default;

	//setVal ,获取任务执行完的返回值
	void setVal(Any any);
	//get方法,用户通过调用这个方法获取task的返回值
	Any get();

private:
	Any any_;		//存储任务的返回值
	Semaphore sem_;		//线程通信信号量
	//指向task
	std::shared_ptr<Task> task_;
	
	std::atomic_bool isValid_;	//返回值是否有效
};

//任务抽象基类
class Task
{
public:
	Task();
	~Task() = default;
	void exec();
	void setResult(Result* res);

	//用户可以从Task继承重写run方法，实现自定义任务类型
	virtual Any run() = 0;		//纯虚函数，类变成抽象类

private:
	Result* result_;
};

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
	Thread(ThreadFunc func);
	//析构
	~Thread();
	//启动线程
	void start();

	//获取线程id
	int getId() const;
private:
	ThreadFunc func_;
	//保存线程id
	static int generateId_;		//静态的成员变量需要在类外初始化
	int threadid_;

};

/*
example:
ThreadPool pool;
pool.start(4);

class MyTask : public Task
{
	public:
		void run() {//线程代码...}
};

pool.submitTask(std::make_shared<MyTask>());
*/
//线程池类型
class ThreadPool
{
public:
	ThreadPool();
	~ThreadPool();

	//设置线程池模式
	void setMode(PoolMode mode);

	//设置taskQue的阈值
	void setTaskQueMaxThreshHold(int threshhold);

	//给线程池池提交任务		//用户调用该接口，传入任务对象，生产任务
	Result submitTask(std::shared_ptr<Task> sp);

	//开启线程池
	void start(int initThreadSize = std::thread::hardware_concurrency()); 
	//std::thread::hardware_concurrency()返回的是cpu核心数量

	//禁止对线程池对象的拷贝与赋值
	ThreadPool(const ThreadPool&) = delete;
	ThreadPool& operator=(const ThreadPool&) = delete;

private:
	//定义线程函数
	void threadFunc(int threadid);

private:
	//std::vector<std::unique_ptr<Thread>> threads_;		//线程列表
	//不用vector，使用map
	std::unordered_map<int, std::unique_ptr<Thread>> threads_;		//线程ID

	int initThreadSize_;			//初始线程数量
	
	//任务队列
	std::queue<std::shared_ptr<Task>> taskQue_;		
	
	std::atomic_int taskSize_;			//任务数量，因为生产者和消费者对会访问该区域，需要用原子操作保持该区域的原子操作
										//这里采用轻量级的atomic
	int taskQueMaxThreshHold_;			//任务队列任务数量阈值

	std::mutex taskQueMtx_;		//互斥锁，保证任务队列的线程安全
	std::condition_variable notFull_;		//条件变量，表示taskQue不满，保障线程通信
	std::condition_variable notEmpty_;
	std::condition_variable exitCond_;		//等待线程资源全部回收

	PoolMode poolmode_;		//当前线程池的工作模式
	std::atomic_bool isPoolRunning_;		//当前线程池启动状态

};

#endif
