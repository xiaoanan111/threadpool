#include"threadpool.h"



const int TASK_MAX_THRESHHOLD = 1024;

//线程池构造
ThreadPool::ThreadPool() 
	:initThreadSize_(4)
	,taskSize_(0)
	,taskQueMaxThreshHold_(TASK_MAX_THRESHHOLD)
	,poolmode_(PoolMode::MODE_FIX)
	,isPoolRunning_(false)
{

}
//线程池析构
ThreadPool::~ThreadPool()
{
	isPoolRunning_ = false;


	////等待线程池里所有的线程结束
	std::unique_lock<std::mutex>lock(taskQueMtx_);
	//对阻塞的线程，没有在执行任务的线程，通知
	notEmpty_.notify_all();

	exitCond_.wait(lock, [&]()->bool {return threads_.size() == 0; });
}
//设置线程池模式
void ThreadPool::setMode(PoolMode mode)
{
	if (!isPoolRunning_)
		return;
	poolmode_ = mode;
}
//设置taskQue的阈值
void ThreadPool::setTaskQueMaxThreshHold(int threshhold)
{
	if (!isPoolRunning_)
		return;
	taskQueMaxThreshHold_ = threshhold;
}

//给线程池池提交任务
Result ThreadPool::submitTask(std::shared_ptr<Task> sp)
{
	//获取锁
	std::unique_lock<std::mutex>lock(taskQueMtx_);
	//线程通信  等待任务队列有空余
	/*while (taskQue_.size() == taskQueMaxThreshHold_)
	{
		notFull_.wait(lock);
	}*/
	//使用lambda
	// notFull_.wait(lock, [&]()->bool {return taskQue_.size() < taskQueMaxThreshHold_; });
	//用户提交任务，阻塞最长时间不能超过1s，否则判断提交失败。
	if (!notFull_.wait_for(lock, std::chrono::seconds(1)
		, [&]()->bool {return taskQue_.size() < taskQueMaxThreshHold_; }))
	{
		//表示1s之后，条件依然未满足
		std::cerr << "task queue is full,submit task fail." << std::endl;
		return Result(sp,false);
	}
	//如果有空余，把任务放入队列
	taskQue_.emplace(sp);
	taskSize_++;

	//由于新放任务，任务队列不空，notEmpty_.notify_all()通知
	notEmpty_.notify_all(); 

	//返回任务result对象
	return Result(sp);
}
//开启线程池
void ThreadPool::start(int initThreadSize)
{
	//设置线程池运行状态
	isPoolRunning_ = true;
	//初始线程个数
	initThreadSize_ = initThreadSize;

	//创建线程对象
	for (int i = 0; i < initThreadSize_; i++)
	{
		//由于在线程池中创建了线程对象，而当线程对象需要启动线程时，需要调用线程池中的线程函数(跨类调用)
		//std::bind()的返回值是一个可调用对象，将其传给Thread的构造函数:std::bind(&ThreadPool::threadFunc,this)
			//用lambda
			auto ptr = std::make_unique<Thread>(std::bind(&ThreadPool::threadFunc, this, std::placeholders::_1));
			int threadId = ptr->getId();
			threads_.emplace(threadId, std::move(ptr));
		//ThreadPool::threads_.emplace_back(std::move(ptr));	//这里需要使用std::move(ptr),转移ptr的所有权，这里std::move(ptr)变成一个右值引用

		
	}

	//启动所有线程  std::vector<std::unique_ptr<Thread>> threads_;	
	for (int i = 0; i < initThreadSize_; i++)
	{
		threads_[i]->start();
	}

}

//定义线程执行函数		线程池的所有线程从任务队列中消费任务
void ThreadPool::threadFunc(int threadid)
{
	for(;;)
	{
		std::shared_ptr<Task> task;
		{	
			//先取锁
			std::unique_lock<std::mutex> lock(taskQueMtx_);
			//等待notEmpty条件
			std::cout << "tid: " << std::this_thread::get_id()
				<<"尝试获取任务..." << std::endl;
			while (!taskQue_.size())
			{
				//线程池要结束，回收线程资源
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
				<<"获取任务成功..." << std::endl;
			//不空，则从任务队列中获取一个任务
			task = taskQue_.front();
			taskQue_.pop();
			taskSize_--;
			//取出一个任务，进行通知
			notFull_.notify_all();		//通知生产者线程
			if (taskQue_.size() > 0)
			{
				notEmpty_.notify_all();		//主要是通知其他消费者线程
			}
		}//作用域保证获取完任务后，释放锁

		//当前线程负责执行该任务
		if (task != NULL)
		{
			//task->run();
			//这个地方需要做的是执行任务，然后把结果通过selVal给Result
			task->exec();
		} 
	} 

}

///////////////////////////线程方法实现//////////////////////////////
//初始化静态成员
int Thread::generateId_ = 0;

//线程的构造函数
Thread::Thread(ThreadFunc func) 
	:func_(func)
	,threadid_(generateId_++)
	
{
	
}
//析构
Thread::~Thread() {}
//启动线程
void Thread::start()
{
	//创建线程并执行线程函数
	std::thread t(func_, threadid_);
	//将线程对象和线程分离
	t.detach();
}

int Thread::getId() const
{
	return threadid_;
}

/////////////////////////////////Task方法实现////////////////////////////////
Task::Task()
	:result_(nullptr) {}

void Task::exec()
{
	if (result_ != nullptr)
	{
		result_->setVal(run());		//这里会发生多态调用，用户提交的任务交给run 
	}
}

void Task::setResult(Result* res)
{
	result_ = res;
}

//////////////////////////////////Result类方法的实现/////////////////////////
Result::Result(std::shared_ptr<Task> task, bool isValid)
	:task_(task)
	,isValid_(isValid)
{
	task_->setResult(this);
}	

void  Result::setVal(Any any)
{
	//存储task的返回值
	this->any_ = std::move(any);
	sem_.post();	//已经获取任务的返回值，增加信号量的资源

}

Any Result::get()		//用户调用
{
	if (!isValid_)
	{
		return " ";
	}
	//any的成员变量是一个unique_ptr
	sem_.wait();		//如果任务没有完，这里会阻塞
	return std::move(any_);
}