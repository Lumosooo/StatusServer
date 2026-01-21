#include "AsioIOServicePool.h"
#include <iostream>
using namespace std;
AsioIOServicePool::AsioIOServicePool(std::size_t size) :_ioServices(size),
_works(size), _nextIOService(0) {
	for (std::size_t i = 0; i < size; ++i) {
		_works[i] = std::unique_ptr<Work>(new Work(_ioServices[i]));//改用make_unique？？可行吗
	}

	//遍历多个ioservice，创建多个线程，每个线程内部启动ioservice
	for (std::size_t i = 0; i < _ioServices.size(); ++i) {
		//emplace_back直接在容器中构造对象，避免了额外的拷贝或移动操作
		_threads.emplace_back([this, i]() {
			_ioServices[i].run();
			}); 
	}
}

AsioIOServicePool::~AsioIOServicePool() {
	Stop();
	std::cout << "AsioIOServicePool destruct" << endl;
}

boost::asio::io_context& AsioIOServicePool::GetIOService() {
	auto& service = _ioServices[_nextIOService++];
	if (_nextIOService == _ioServices.size()) {
		_nextIOService = 0;
	}
	return service;
}

void AsioIOServicePool::Stop() {
	//因为仅仅执行work.reset并不能让iocontext从run的状态中退出
	//当iocontext已经绑定了读或写的监听事件后，还需要手动stop该服务。
	for (auto& work : _works) {
		//把服务先停止
		/*	所有阻塞在 run()的线程会被立即唤醒
			run()方法会立即返回
			正在执行的回调会继续完成，但新的操作不会被处理
			未完成的异步操作会被取消*/
		work->get_io_context().stop();
		work.reset();// 释放Work对象，work变为空指针
	}

	for (auto& t : _threads) {
		t.join();
	}
}