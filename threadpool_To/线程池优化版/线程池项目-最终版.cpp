#include<iostream>
#include<functional>
#include<thread>
#include<future>
#include<chrono>

#include "threadpool.h"
/*
* 1.submitTask(sum,1,2);
* 2.使用c++中提供的能接收线程任务的返回结果值（不用手写的result），使用packaged_task（async也可以）
*/

int sum1(int a, int b)
{
	std::this_thread::sleep_for(std::chrono::seconds(2));
	return a + b;
}

int sum2(int a, int b,int c)
{
	std::this_thread::sleep_for(std::chrono::seconds(5));
	return a + b+c;
}

int main()
{
	{
		ThreadPool pool;
		pool.start();

		std::future<int> r1 = pool.submitTask(sum1, 100, 20);
		std::future<int> r2 = pool.submitTask(sum1, 10, 10);
		std::future<int> r3 = pool.submitTask(sum1, 10, 40);
		std::future<int> r4 = pool.submitTask(sum2, 10, 20, 30);
		std::future<int> r5 = pool.submitTask(sum1, 10, 50);




		std::cout << r1.get() << std::endl;
		std::cout << r2.get() << std::endl;
		std::cout << r3.get() << std::endl;
		std::cout << r4.get() << std::endl;
		std::cout << r5.get() << std::endl;
	}
	std::cin.get();
}