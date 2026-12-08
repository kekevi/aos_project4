#pragma once

#include <chrono>
#include <stdexcept>
#include <thread>
#include <grpcpp/grpcpp.h>

#include "mapreduce_spec.h"
#include "file_shard.h"
#include "masterworker.pb.h"
#include "masterworker.grpc.pb.h"
#include "constants.h"
#include "taskqueue.h"

/* CS6210_TASK: Handle all the bookkeeping that Master is supposed to do.
	This is probably the biggest task for this project, will test your understanding of map reduce */
class Master {
	public:
		/* DON'T change the function signature of this constructor */
		Master(const MapReduceSpec&, const std::vector<FileShard>&);

		/* DON'T change this function's signature */
		bool run();

	private:
		/* NOW you can add below, data members and member functions as per the need of your implementation*/
		class MasterServerImpl : public masterworker::MasterService::Service {
			public:
				explicit MasterServerImpl(Master& master) : master_(master) {};
				grpc::Status GetTask(grpc::ServerContext* context, const masterworker::GetTaskRequest* request, masterworker::GetTaskResponse* response) override {
					/* outline:
					1. acquire lock and see if there's a task available
					2a. if not, return task of task_type_none
					2b. if so, pop a task from the tasks, add it to the assigned_tasks with a new TaskContext
					*/
					masterworker::Task task;
					auto worker_id = request->info().id();
					{
						std::lock_guard<std::mutex> lock(master_.mtx_);
						if (!master_.tasks_.HasPending()) {
							task = NoneTask();
						} else {
							std::cout << "Assigned task to " << worker_id << std::endl;
							task = master_.tasks_.Assign(worker_id);
						}
					}
					*response->mutable_task() = task;
					return grpc::Status::OK;
				}

  				grpc::Status NotifyProgress(grpc::ServerContext* context, const masterworker::NotifyProgressRequest* request, masterworker::NotifyProgressResponse* response) override {
					/* outline:
					1. check if the task_id is in assigned_tasks
					2a. if not, return ACTION_STOP (as task should not be continued)
					2b. if so, check the progress type
					3a. if UNSPECIFIED --> ignore + log
					3b. if WORKING --> update progress_by
					3c. if COMPLETED --> remove task from assigned
					3d. if FAILED --> re-enque task into tasks + log
					*/
					auto worker_id = request->info().id();
					TaskId task_id = request->task_id();
					auto progress_type = request->progress();
					{
						std::lock_guard<std::mutex> lock(master_.mtx_);
						if (!master_.tasks_.IsAssigned(task_id)) {
							response->set_action(masterworker::NotifyProgressResponse::ACTION_STOP);
							return grpc::Status::OK;
						}

						const TaskContext& assigned_task = master_.tasks_.GetAssignedTask(task_id);
						if (assigned_task.worker_id != worker_id) {
							std::cerr << "Worker " << worker_id << " attempted to update a task not assigned to them." << std::endl;
							response->set_action(masterworker::NotifyProgressResponse::ACTION_STOP);
							return grpc::Status::OK;
						} 

						switch (progress_type) {
							case masterworker::NotifyProgressRequest::PROGRESS_UNSPECIFIED: {
								std::cerr << "Warning: worker " << worker_id << " passed unspecified progress" << std::endl;
								response->set_action(masterworker::NotifyProgressResponse::ACTION_CONTINUE);
								return grpc::Status::OK;
							}
							case masterworker::NotifyProgressRequest::PROGRESS_WORKING: {
								master_.tasks_.ProgressAssignedTask(task_id);
								response->set_action(masterworker::NotifyProgressResponse::ACTION_CONTINUE);
								return grpc::Status::OK;
							}
							case masterworker::NotifyProgressRequest::PROGRESS_COMPLETED: {
								master_.tasks_.CompleteAssignedTask(task_id);
								response->set_action(masterworker::NotifyProgressResponse::ACTION_CONTINUE);
								return grpc::Status::OK;
							}
							case masterworker::NotifyProgressRequest::PROGRESS_FAILED: {
								master_.tasks_.Requeue(task_id);
								response->set_action(masterworker::NotifyProgressResponse::ACTION_STOP);
								return grpc::Status::OK;
							}
							default: {
								std::cerr << "Worker " << worker_id << " passed unknown progress " << progress_type << std::endl;
								response->set_action(masterworker::NotifyProgressResponse::ACTION_UNSPECIFIED);
								return grpc::Status(grpc::StatusCode::UNIMPLEMENTED, "Unknown progress type");
							}
						}
					}
				}
			private:
				Master& master_;
				masterworker::Task NoneTask() {
					masterworker::Task task;
					task.set_task_type(masterworker::Task::TASK_TYPE_NONE);
					return task;
				}
		};
		
		// initialization fields
		const MapReduceSpec& mr_spec_;
		const std::vector<FileShard>& file_shards_;
		std::filesystem::path im_dir_;
		
		// runtime data structures
		TaskQueue tasks_;
		std::mutex mtx_;
		std::unique_ptr<MasterServerImpl> service_;
		std::unique_ptr<grpc::Server> server_;

		/** Starts server on grpc-managed thread. Reference server_ field to shutdown. */
		bool StartServer() {
			service_ = std::make_unique<MasterServerImpl>(*this);
			grpc::ServerBuilder builder;
			builder.AddListeningPort(std::string(MASTER_HOST), grpc::InsecureServerCredentials());
			builder.RegisterService(service_.get());

			server_ = builder.BuildAndStart();
			if (!server_) {
				std::cerr << "Failed to start Master server on " << MASTER_HOST << std::endl;
				return false;
			}
			return true;
		}

		void tick_until_done() {
			while (true) {
				{
					std::lock_guard<std::mutex> lock(mtx_);
					size_t n_reaped = tasks_.ReapExpired();
					if (tasks_.AllDone()) {
						break;
					}
					if (n_reaped > 0) {
						std::cout << "Reaped " << n_reaped << " tasks that expired." << std::endl;
					}
				}
				std::this_thread::sleep_for(std::chrono::milliseconds(PROGRESS_PERIOD_MS));
			}
		}

		bool reset_intermediate_directory() {
			std::error_code ec;
			std::filesystem::remove_all(im_dir_, ec);
			if (ec) {
				std::cerr << "Failed to clear '" << im_dir_ << "' due to: " << ec.message() << std::endl;
				return false;
			}
			std::filesystem::create_directories(im_dir_, ec);
			if (ec) {
				std::cerr << "Failed to create intermediate directory '" << im_dir_ << "' due to: " << ec.message() << std::endl;
				return false;
			}
			return true;
		}

		void create_map_tasks() {
			std::lock_guard<std::mutex> lock(mtx_);
			// TODO: add multiple shards to a task
			for (size_t i = 0; i < file_shards_.size(); ++i) {
				const FileShard& shard = file_shards_[i];

				masterworker::Task task;
				task.set_timeout_ms(DEFAULT_TASK_TIMEOUT_MS);
				task.set_task_name(mr_spec_.user_id);
				task.set_task_type(masterworker::Task::TASK_TYPE_MAP);
				auto* map_args = task.mutable_map_args();
				map_args->set_map_id(i);
				map_args->set_n_reducers(mr_spec_.n_output_files);
				map_args->set_intermediate_directory(im_dir_.string());
				*map_args->add_file_shards() = shard.proto_FileShard();

				tasks_.AddTask(std::move(task));
			}
		}

		void create_reduce_tasks() {
			std::lock_guard<std::mutex> lock(mtx_);
			for (size_t i = 0; i < mr_spec_.n_output_files; ++i) {
				masterworker::Task task;
				task.set_timeout_ms(DEFAULT_TASK_TIMEOUT_MS);
				task.set_task_name(mr_spec_.user_id);
				task.set_task_type(masterworker::Task::TASK_TYPE_REDUCE);
				auto* reduce_args = task.mutable_reduce_args();
				reduce_args->set_reduce_id(i);
				reduce_args->set_n_shards(file_shards_.size()); // TODO: add multiple shards to a task
				reduce_args->set_out_directory(mr_spec_.output_dir);
				reduce_args->set_intermediate_directory(im_dir_.string());

				tasks_.AddTask(std::move(task));
			}
		}
};


/* CS6210_TASK: This is all the information your master will get from the framework.
	You can populate your other class data members here if you want */
Master::Master(const MapReduceSpec& mr_spec, const std::vector<FileShard>& file_shards) :
	mr_spec_(mr_spec), file_shards_(file_shards) {
	/*
	Outline:
	1. initialize a task queue to track what tasks have yet to be assigned; tracked by task.id
	2. initialize a list of tasks stored in a map
	3. will have to use a mutex when messing with it
	*/
	im_dir_ = std::filesystem::absolute(std::filesystem::path(mr_spec_.output_dir)) / INTERMEDIATE_SUB_DIR;
}


/* CS6210_TASK: Here you go. once this function is called you will complete whole map reduce task and return true if succeeded */
bool Master::run() {
	/*
	Outline:
	1. generate map tasks
	2. spawn grpc server thread that's in charge of managing the tasks with workers
	3. routinely tick and clean assigned_tasks / tasks NOTE: re-enquing a task must create a new task id!
	4. continue until all tasks (tasks + assigned) is empty
	5. generate reduce tasks
	6. routinely tick and clean assigned_tasks / tasks NOTE: re-enquing a task must create a new task id!
	5. continue until all tasks (tasks + assigned) is empty
	6. done
	*/
	std::cout << "Master::run() started" << std::endl;
	
	// generate and add map tasks
	reset_intermediate_directory();
	create_map_tasks();

	if (!StartServer()) {
		return false;
	}
	std::cout << "Master::run() server started" << std::endl;

	tick_until_done();
	std::cout << "Finished all map tasks" << std::endl;
	
	create_reduce_tasks();
	tick_until_done();
	std::cout << "Finished all reduce tasks" << std::endl;
	std::filesystem::remove_all(im_dir_); // delete intermediate folder completely (required by description.md)

	server_->Shutdown();
	return true;
}