#pragma once

#include <vector>
#include <string>
#include <iostream>
#include "mapreduce_spec.h"
#include "masterworker.pb.h"

using std::string;
namespace fs = std::filesystem;

static size_t find_newline_before(const size_t bytes, const string& file, const size_t start_offset);

/* CS6210_TASK: Create your own data structure here, where you can hold information about file splits,
     that your master would use for its own bookkeeping and to convey the tasks to the workers for mapping */
struct FileShard {
     string path; // absolute path to a file
     size_t start; // slice start, as byte offset from start of file
     size_t end; // slice end, as byte offset from start of file

     masterworker::FileShard proto_FileShard() const {
          masterworker::FileShard shard;
          shard.set_path(this->path);
          shard.set_start(this->start);
          shard.set_end(this->end);
          return shard;
     }
};


/* CS6210_TASK: Create fileshards from the list of input files, map_kilobytes etc. using mr_spec you populated  */ 
/**
 * shard_files breaks a list of files into multiple file shards. A single file can only be broken
 * into multiple shard, and no shard can span multiple files. 
 * 
 * TODO: ensure shard boundaries are aligned to newlines, s.t. consecutive shards of the same
 * file must span across different lines of the full file
 */
inline bool shard_files(const MapReduceSpec& mr_spec, std::vector<FileShard>& fileShards) {
     auto& input_files = mr_spec.input_files;
     // auto& output_dir = mr_spec.output_dir; // not needed unless we need tmp locations
     const size_t map_kilobytes = mr_spec.map_kilobytes;
     const size_t max_bytes = map_kilobytes * 1024;

     for (auto& file : input_files) {
          try {
               // 1 file can have multiple shards & no shard spans multiple files.
               const size_t file_size = std::filesystem::file_size(file);
               size_t shard_start = 0;
               while (shard_start < file_size) {
                    const size_t boundary = find_newline_before(max_bytes, file, shard_start);
                    const size_t shard_end = (boundary < file_size) ? boundary + 1 : file_size;
                    fileShards.push_back(FileShard{file, shard_start, shard_end});
                    shard_start = shard_end;
               }
          } catch (const std::exception& e) {
               std::cerr << "Failed to shard file " << file << " with: " << e.what() << std::endl;
               return false;
          } catch (...) {
               std::cerr << "Failed to shard file " << file << std::endl;
               return false;
          }
     }

	return true;
}

/**
 * Opens the file and returns the bytes offset of the first newline before 
 * (start_offset + bytes) into the file, or the end of the file if over.
 * ```
 *       0               eof
 * file: |----------------|
 * slice:        |------------|
 *             start        +bytes
 * ```
 */
static size_t find_newline_before(const size_t bytes, const string& file, const size_t start_offset) {
     const size_t file_size = fs::file_size(file);
     // ensure slice would be in file
     if (start_offset > file_size) {
          return file_size;
     }
     size_t slice_end = start_offset + bytes;
     if (slice_end >= file_size) {
          return file_size;
     }

     std::ifstream stream(file, std::ios::binary);
     if (!stream) {
          throw std::runtime_error("Cannot open file: " + file);
     }
     
     constexpr size_t BUFFER_SIZE = 2048;
     std::vector<char> buffer(BUFFER_SIZE);
     size_t cursor = slice_end;
     while (cursor > start_offset) {
          size_t chunk_len = std::min(BUFFER_SIZE, cursor - start_offset);
          size_t chunk_start = cursor - chunk_len; // relative to start of file

          stream.seekg(chunk_start, std::ios::beg);
          stream.read(buffer.data(), chunk_len);
          size_t actual_bytes_read = stream.gcount();
          if (actual_bytes_read == 0) {
               break;
          }

          for (size_t i = actual_bytes_read; i > 0; i--) {
               if (buffer[i-1] == '\n') {
                    return chunk_start + (i-1);
               }
          }

          cursor = chunk_start;
     }
     
     std::cerr << "WARNING: No newline found in slice of size " << bytes << ". Extending slice to end of line." << std::endl;
     stream.clear();
     stream.seekg(slice_end, std::ios::beg);
     size_t pos = slice_end;
     char c;
     while (stream.get(c)) {
          if (c == '\n') {
               return pos;
          };
          ++pos;
     }
     return file_size;
}