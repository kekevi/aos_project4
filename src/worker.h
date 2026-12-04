#pragma once

#include <grpcpp/grpcpp.h>
#include <stdexcept>
#include <chrono>
#include <mr_task_factory.h>
#include "mr_tasks.h"
#include "masterworker.pb.h"
#include "masterworker.grpc.pb.h"
#include "constants.h"

using masterworker::MasterService;

class MasterClient {
	public:
		MasterClient(const std::string& host)
		: host_(host) {
			channel_ = grpc::CreateChannel(host_, grpc::InsecureChannelCredentials());
			stub_ = MasterService::NewStub(channel_);
		}

		masterworker::Task GetTask(const std::string& worker_id) {
			auto info = build_worker_info(worker_id);
			masterworker::GetTaskRequest req;
			req.set_allocated_info(&info);

			masterworker::GetTaskResponse res;
			auto context = build_context().get();
			grpc::Status status = stub_->GetTask(context, req, &res);

			if (status.ok()) {
				return res.task();
			} else {
				std::cerr << "GetTask failed: " << status.error_code() << ": " << status.error_message() << std::endl;
				throw std::runtime_error("GetTask grpc client failure");
			}
		}

		masterworker::NotifyProgressResponse_Action NotifyProgress(
			const std::string& worker_id, 
			const int task_id, 
			masterworker::NotifyProgressRequest::Progress progress
		) {
			auto info = build_worker_info(worker_id);
			masterworker::NotifyProgressRequest req;
			req.set_allocated_info(&info);
			req.set_task_id(task_id);
			req.set_progress(progress);

			masterworker::NotifyProgressResponse res;
			auto context = build_context().get();
			grpc::Status status = stub_->NotifyProgress(context, req, &res);

			if (status.ok()) {
				return res.action();
			} else {
				std::cerr << "NotifyProgress failed: " << status.error_code() << ": " << status.error_message() << std::endl;
				throw std::runtime_error("NotifyProgress grpc client failure");
			}
		}
	
	private:
		std::string host_;
		std::shared_ptr<grpc::Channel> channel_;
		std::unique_ptr<MasterService::Stub> stub_;

		masterworker::WorkerInfo build_worker_info(const std::string& worker_id) {
			masterworker::WorkerInfo info;
			info.set_id(worker_id);
			return info;
		}

		std::unique_ptr<grpc::ClientContext> build_context() {
			auto ctx = std::make_unique<grpc::ClientContext>();
			return ctx;
		}
};


/* CS6210_TASK: Handle all the task a Worker is supposed to do.
	This is a big task for this project, will test your understanding of map reduce */
class Worker {

	public:
		/* DON'T change the function signature of this constructor */
		Worker(std::string ip_addr_port);

		/* DON'T change this function's signature */
		bool run();

	private:
		/* NOW you can add below, data members and member functions as per the need of your implementation*/
		std::string worker_id_;
		MasterClient client_;
};


/* CS6210_TASK: ip_addr_port is the only information you get when started.
	You can populate your other class data members here if you want */
Worker::Worker(std::string ip_addr_port): client_(ip_addr_port) {
	std::cout << "Worker started on " << ip_addr_port << ".\n";
	worker_id_ = ip_addr_port;
}

extern std::shared_ptr<BaseMapper> get_mapper_from_task_factory(const std::string& user_id);
extern std::shared_ptr<BaseReducer> get_reducer_from_task_factory(const std::string& user_id);

/* CS6210_TASK: Here you go. once this function is called your woker's job is to keep looking for new tasks 
	from Master, complete when given one and again keep looking for the next one.
	Note that you have the access to BaseMapper's member BaseMapperInternal impl_ and 
	BaseReduer's member BaseReducerInternal impl_ directly, 
	so you can manipulate them however you want when running map/reduce tasks*/
bool Worker::run() {
	/*
	Outline: worker pulls from master model

	1. start grpc client and bind to master (NOTE: assume fixed localhost:port for master)
	2. start state machine loop:
	3. response = master.GetTask
	    a. response.task_type is none? ==> sleep T ms
		b. response.task_type is map or reduce task? ==> new thread with map()/reduce() with response.args
	4. worker's main thread:
	    - routinely calls master.NotifyProgress (if thread is still up and running)
		- handles timeout logic for killing child thread if it takes too long
	*/

	// TODO: setup code
	while (true) {
		auto task = client_.GetTask(worker_id_);
		auto task_type = task.task_type();
		
		switch (task_type) {
			case masterworker::Task_TaskType::Task_TaskType_TASK_TYPE_NONE: {
				// TODO: sleep
				break;
			}
			case masterworker::Task_TaskType::Task_TaskType_TASK_TYPE_MAP: {
				// TODO: spawn thread to execute
				break;
			}
			case masterworker::Task_TaskType::Task_TaskType_TASK_TYPE_REDUCE: {
				break;
			}
			default:
				std::cerr << "Unknown TaskType of '" << task_type << "' received." << std::endl;
				break;
		}
	}

	

	/*  Below 5 lines are just examples of how you will call map and reduce
		Remove them once you start writing your own logic */ 
	std::cout << "worker.run(), I 'm not ready yet" <<std::endl;
	auto mapper = get_mapper_from_task_factory("cs6210");
	mapper->map("I m just a 'dummy', a \"dummy line\"");
	auto reducer = get_reducer_from_task_factory("cs6210");
	reducer->reduce("dummy", std::vector<std::string>({"1", "1"}));
	return true;
}
