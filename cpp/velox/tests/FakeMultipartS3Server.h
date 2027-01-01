/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once

#include <algorithm>
#include <atomic>
#include <cctype>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <fmt/format.h>

#include "velox/common/base/Exceptions.h"

namespace gluten::test {

/// An HTTP server with just enough of the S3 multipart upload protocol to test a writer against it, including what a
/// real service does not do on demand: fail or delay a given part. Connections are served in parallel.
class FakeMultipartS3Server {
 public:
  /// Called with the part number before a part is stored. Returns the HTTP status to answer.
  using PartHandler = std::function<int(int)>;

  FakeMultipartS3Server() {
    listenFd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t length = sizeof(address);
    VELOX_CHECK_EQ(::bind(listenFd_, reinterpret_cast<sockaddr*>(&address), length), 0);
    VELOX_CHECK_EQ(::getsockname(listenFd_, reinterpret_cast<sockaddr*>(&address), &length), 0);
    VELOX_CHECK_EQ(::listen(listenFd_, 128), 0);
    port_ = ntohs(address.sin_port);
    acceptThread_ = std::thread([this]() { acceptLoop(); });
  }

  ~FakeMultipartS3Server() {
    stopped_ = true;
    acceptThread_.join();
    for (auto& thread : connectionThreads_) {
      thread.join();
    }
    ::close(listenFd_);
  }

  void onPart(PartHandler handler) {
    partHandler_ = std::move(handler);
  }

  std::string endpoint() const {
    return fmt::format("http://127.0.0.1:{}", port_);
  }

  /// The content of a completed object. Fails if it does not exist.
  std::string object(const std::string& path) {
    std::lock_guard<std::mutex> lock(mutex_);
    return objects_.at(path);
  }

  bool hasObject(const std::string& path) {
    std::lock_guard<std::mutex> lock(mutex_);
    return objects_.count(path) > 0;
  }

  /// Sizes of the parts of a completed object, in the order the client listed them.
  std::vector<size_t> partSizes(const std::string& path) {
    std::lock_guard<std::mutex> lock(mutex_);
    return partSizes_[path];
  }

  int partsReceived() const {
    return partsReceived_;
  }

  int maxConcurrentParts() const {
    return maxConcurrentParts_;
  }

  int aborts() const {
    return aborts_;
  }

  /// Uploads neither completed nor aborted.
  size_t openUploads() {
    std::lock_guard<std::mutex> lock(mutex_);
    return uploads_.size();
  }

 private:
  struct Response {
    int status{200};
    std::string body;
    std::string headers;
  };

  void acceptLoop() {
    while (!stopped_) {
      pollfd listener{listenFd_, POLLIN, 0};
      if (::poll(&listener, 1, 20) <= 0) {
        continue;
      }
      const int fd = ::accept(listenFd_, nullptr, nullptr);
      if (fd >= 0) {
        connectionThreads_.emplace_back([this, fd]() {
          serve(fd);
          ::close(fd);
        });
      }
    }
  }

  static std::string header(const std::string& head, const std::string& name) {
    std::string lower = head;
    std::transform(lower.begin(), lower.end(), lower.begin(), [](unsigned char c) { return std::tolower(c); });
    const auto start = lower.find("\r\n" + name + ": ");
    if (start == std::string::npos) {
      return "";
    }
    const auto value = start + name.size() + 4;
    return head.substr(value, head.find("\r\n", value) - value);
  }

  static std::string queryValue(const std::string& target, const std::string& name) {
    const auto start = target.find(name + "=");
    if (start == std::string::npos) {
      return "";
    }
    const auto value = start + name.size() + 1;
    return target.substr(value, target.find('&', value) - value);
  }

  static void sendAll(int fd, const std::string& data) {
    for (size_t sent = 0; sent < data.size();) {
      const auto n = ::send(fd, data.data() + sent, data.size() - sent, MSG_NOSIGNAL);
      if (n <= 0) {
        return;
      }
      sent += n;
    }
  }

  // Removes the chunk framing of a chunked or aws-chunked body.
  static std::string decodeChunks(const std::string& body) {
    std::string result;
    size_t position = 0;
    while (position < body.size()) {
      const auto size = std::stoull(body.substr(position, 16), nullptr, 16);
      if (size == 0) {
        break;
      }
      position = body.find("\r\n", position) + 2;
      result.append(body, position, size);
      position += size + 2;
    }
    return result;
  }

  void serve(int fd) {
    timeval timeout{.tv_sec = 5, .tv_usec = 0};
    ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    std::string request;
    std::vector<char> chunk(1 << 16);
    auto receive = [&]() {
      const auto n = ::recv(fd, chunk.data(), chunk.size(), 0);
      if (n > 0) {
        request.append(chunk.data(), n);
      }
      return n > 0;
    };
    size_t headEnd;
    while ((headEnd = request.find("\r\n\r\n")) == std::string::npos) {
      if (!receive()) {
        return;
      }
    }
    const auto head = request.substr(0, headEnd + 2);
    if (!header(head, "expect").empty()) {
      sendAll(fd, "HTTP/1.1 100 Continue\r\n\r\n");
    }
    const bool chunked = header(head, "transfer-encoding") == "chunked";
    const auto lengthHeader = header(head, "content-length");
    const size_t length = lengthHeader.empty() ? 0 : std::stoull(lengthHeader);
    const auto bodyStart = headEnd + 4;
    auto complete = [&]() {
      return chunked ? request.size() >= bodyStart + 5 && request.compare(request.size() - 4, 4, "\r\n\r\n") == 0
                     : request.size() >= bodyStart + length;
    };
    while (!complete()) {
      if (!receive()) {
        return;
      }
    }
    auto body = request.substr(bodyStart);
    if (chunked) {
      body = decodeChunks(body);
    }
    if (header(head, "content-encoding").find("aws-chunked") != std::string::npos) {
      body = decodeChunks(body);
    }

    const auto methodEnd = head.find(' ');
    const auto method = head.substr(0, methodEnd);
    const auto target = head.substr(methodEnd + 1, head.find(' ', methodEnd + 1) - methodEnd - 1);
    const auto response = handle(method, target, std::move(body));
    sendAll(
        fd,
        fmt::format(
            "HTTP/1.1 {} Status\r\nConnection: close\r\nContent-Length: {}\r\n{}\r\n{}",
            response.status,
            response.body.size(),
            response.headers,
            method == "HEAD" ? "" : response.body));
  }

  Response handle(const std::string& method, const std::string& target, std::string body) {
    const auto path = target.substr(0, target.find('?'));
    const auto uploadId = queryValue(target, "uploadId");
    if (method == "PUT" && !uploadId.empty()) {
      return putPart(uploadId, std::stoi(queryValue(target, "partNumber")), std::move(body));
    }

    std::lock_guard<std::mutex> lock(mutex_);
    if (method == "HEAD") {
      const bool isBucket = path.find('/', 1) == std::string::npos || path.back() == '/';
      return {isBucket || objects_.count(path) > 0 ? 200 : 404, "", ""};
    }
    if (method == "PUT") {
      objects_[path] = std::move(body);
      return {200, "", "ETag: \"object\"\r\n"};
    }
    if (method == "DELETE") {
      ++aborts_;
      uploads_.erase(uploadId);
      return {204, "", ""};
    }
    if (uploadId.empty()) {
      const auto id = fmt::format("upload{}", ++lastUpload_);
      uploads_[id];
      return {
          200,
          fmt::format("<InitiateMultipartUploadResult><UploadId>{}</UploadId></InitiateMultipartUploadResult>", id),
          ""};
    }
    return completeUpload(path, uploadId, body);
  }

  Response putPart(const std::string& uploadId, int number, std::string body) {
    ++partsReceived_;
    const int concurrent = ++concurrentParts_;
    int max = maxConcurrentParts_;
    while (concurrent > max && !maxConcurrentParts_.compare_exchange_weak(max, concurrent)) {
    }
    const int status = partHandler_ ? partHandler_(number) : 200;
    --concurrentParts_;
    if (status != 200) {
      return {status, "<Error><Code>AccessDenied</Code><Message>Scripted part failure</Message></Error>", ""};
    }
    std::lock_guard<std::mutex> lock(mutex_);
    uploads_[uploadId][number] = std::move(body);
    return {200, "", fmt::format("ETag: \"etag{}\"\r\n", number)};
  }

  // Concatenates the parts in the order the request lists them, and checks that order and the ETags as S3 does.
  Response completeUpload(const std::string& path, const std::string& uploadId, const std::string& body) {
    auto& parts = uploads_[uploadId];
    std::string object;
    std::vector<size_t> sizes;
    int previous = 0;
    for (auto position = body.find("<Part>"); position != std::string::npos; position = body.find("<Part>", position)) {
      const auto part = body.substr(position, body.find("</Part>", position) - position);
      const auto numberStart = part.find("<PartNumber>") + 12;
      const int number = std::stoi(part.substr(numberStart));
      // The ETag comes back with its quotes, escaped or not.
      const auto etag = fmt::format("etag{}", number);
      const auto etagEnd = part.find(etag) == std::string::npos ? std::string::npos : part.find(etag) + etag.size();
      if (number <= previous || parts.count(number) == 0 || etagEnd >= part.size() || std::isdigit(part[etagEnd])) {
        return {400, "<Error><Code>InvalidPartOrder</Code><Message>Bad part list</Message></Error>", ""};
      }
      previous = number;
      sizes.push_back(parts[number].size());
      object += parts[number];
      position += part.size();
    }
    objects_[path] = std::move(object);
    partSizes_[path] = std::move(sizes);
    uploads_.erase(uploadId);
    return {200, "<CompleteMultipartUploadResult><ETag>done</ETag></CompleteMultipartUploadResult>", ""};
  }

  int listenFd_{-1};
  int port_{0};
  std::atomic<bool> stopped_{false};
  std::thread acceptThread_;
  std::vector<std::thread> connectionThreads_;
  PartHandler partHandler_;
  std::atomic<int> partsReceived_{0};
  std::atomic<int> concurrentParts_{0};
  std::atomic<int> maxConcurrentParts_{0};
  std::atomic<int> aborts_{0};

  std::mutex mutex_;
  int lastUpload_{0};
  std::map<std::string, std::map<int, std::string>> uploads_;
  std::map<std::string, std::string> objects_;
  std::map<std::string, std::vector<size_t>> partSizes_;
};

} // namespace gluten::test
