#define _CRT_SECURE_NO_WARNINGS

#include<iostream>
#include<chrono>
#include"threadpool.h"


using ulong = unsigned long long;
/*
* 有些场景，是希望能够拿到线程执行任务的返回值的
* 显然在一些网络连接场景中，只需要新用户连接，这种线程池中的线程只需要做已连接用户的读写数据就可以了，不需要返回值
*/
class Mytask : public Task
{
public:
	Mytask(int begin,int end)
		:begin_(begin)
		,end_(end)
	{
	}
	//问题1：如何使run()可以返回任意类型？
	//在java/python中，有一个object类型，它是其他所有类型的基类，参考这一思想
	//c++17提出了 Any类型
	 Any run()
	{
		std::cout << "tid: " << std::this_thread::get_id()
			<<" begin!" << std::endl;
		ulong sum = 0;
		for (ulong i = begin_; i <= end_; i++)
			sum += i;
		std::cout << "tid: " << std::this_thread::get_id()
			<< "end!" << std::endl;

		return sum;			//如何接收pool.submit的返回值？
	}

private:
	int begin_;
	int end_;

};

int main() 
{
	{
	ThreadPool pool;
	pool.start();

	Result res1 = pool.submitTask(std::make_shared<Mytask>(1, 100000000));
	Result res2 = pool.submitTask(std::make_shared<Mytask>(1, 100000000));
	Result res3 = pool.submitTask(std::make_shared<Mytask>(1, 100000000));
	Result res4 = pool.submitTask(std::make_shared<Mytask>(1, 100000000));
	Result res5 = pool.submitTask(std::make_shared<Mytask>(1, 100000000));
	Result res6 = pool.submitTask(std::make_shared<Mytask>(1, 100000000));
	
	ulong sum1 = res1.get().cast_<ulong>();
	//std::cout << sum1 << std::endl;
	}

	std::cout << "main thread over!" << std::endl;

	std::cin.get();

	#if 0
	{
	ThreadPool pool;
	pool.start();

	//问题2：如何设计Result？
	Result res1 = pool.submitTask(std::make_shared<Mytask>(1, 100000000));
	Result res2 = pool.submitTask(std::make_shared<Mytask>(100000001, 200000000));
	Result res3 = pool.submitTask(std::make_shared<Mytask>(200000001, 300000000));
	Result res4 = pool.submitTask(std::make_shared<Mytask>(200000001, 300000000));


	ulong sum1 = res1.get().cast_<ulong>();			//将get返回的Any类型转成具体类型
	ulong sum2 = res2.get().cast_<ulong>();
	ulong sum3 = res3.get().cast_<ulong>();



	std::cout << (sum1 + sum2 + sum3) << std::endl;

	}

	//std::cin.get();
	#endif
}