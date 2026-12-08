#pragma once
#include <chrono>
#include <stdexcept>
#include <grpcpp/grpcpp.h>
#include "masterworker.pb.h"
#include "masterworker.grpc.pb.h"
#include "constants.h"


typedef int64_t TaskId; // apparently `using` is actual cpp

struct TaskContext {
	std::string worker_id;
	masterworker::Task task;
	std::chrono::steady_clock::time_point progress_by; // ts when progress must be refreshed by

	TaskContext(std::string worker_id, masterworker::Task task) : worker_id(worker_id), task(task), progress_by(next_progress_ts()) {}
	TaskContext(std::string worker_id, masterworker::Task task, std::chrono::steady_clock::time_point initial_exp) : worker_id(worker_id), task(task), progress_by(initial_exp) {}
	static std::chrono::steady_clock::time_point next_progress_ts() {
		return std::chrono::steady_clock::now() + std::chrono::milliseconds(PROGRESS_PERIOD_MS);
	}
};

/**
 * Tracker on pending and assigned tasks. Not thread safe.
 */
class TaskQueue {
    public:
        void AddTask(masterworker::Task task) {
            TaskId id = generate_task_id();
            task.set_id(id);
            tasks_.emplace(id, std::move(task));
        }

        /** Moves the next task on the queue to assigned. */
        masterworker::Task Assign(const std::string& worker_id) {
            if (tasks_.empty()) {
                throw std::runtime_error("No unassigned/pending tasks to assign.");
            }
            auto node = tasks_.extract(tasks_.begin());
            masterworker::Task task = std::move(node.mapped());
            assigned_tasks_.emplace(node.key(), TaskContext(worker_id, task));
            return task;
        }

        /** @returns whether the task is assigned */
        bool IsAssigned(TaskId task_id) {
            return assigned_tasks_.count(task_id);
        }

        /** @throws when task_id is not assigned */
        const TaskContext& GetAssignedTask(TaskId task_id) {
            return assigned_tasks_.at(task_id);
        }

        bool ProgressAssignedTask(TaskId task_id) {
            auto it = assigned_tasks_.find(task_id);
            if (it == assigned_tasks_.end()) {
                return false;
            }
            it->second.progress_by = TaskContext::next_progress_ts();
            return true;
        }

        bool CompleteAssignedTask(TaskId task_id) {
            return assigned_tasks_.erase(task_id) > 0;
        }

        /** 
         * Moves an assigned task back into the queue under a new task_id. 
         * @returns false if task_id was not originally assigned
         */
        bool Requeue(TaskId task_id) {
            auto it = assigned_tasks_.find(task_id);
            if (it == assigned_tasks_.end()) return false;
            requeue(it);
            return true;
        }

        /** Whether there are any unassigned tasks. */
        bool HasPending() {
            return !tasks_.empty();
        }

        /** Whether there are any tasks at all, pending or assigned. */
        bool AllDone() {
            return assigned_tasks_.empty() && tasks_.empty();
        }

        /**
         * Moves expired assigned tasks back to pending if past its progress_by date.
         * @returns number of expired tasks
         */
        size_t ReapExpired() {
            auto now = std::chrono::steady_clock::now();
            size_t n = 0;
            for (auto it = assigned_tasks_.begin(); it != assigned_tasks_.end();) {
                if (it->second.progress_by < now) {
                    it = requeue(it);
                    ++n;
                } else {
                    ++it;
                }
            }
            return n;
        }

    private:
        std::map<TaskId, masterworker::Task> tasks_;
		std::map<TaskId, TaskContext> assigned_tasks_;

        std::map<TaskId, TaskContext>::iterator requeue(std::map<TaskId, TaskContext>::iterator it) {
            AddTask(std::move(it->second.task));
            return assigned_tasks_.erase(it);
        }

        TaskId task_counter_ = 100;
		TaskId generate_task_id() {
			return task_counter_++;
		}
};