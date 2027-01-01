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

#include "filesystem/GlutenS3FileSystem.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

#include <fmt/format.h>
#include <glog/logging.h>

#include "tests/FakeMultipartS3Server.h"
#include "utils/ConfigExtractor.h"
#include "velox/common/config/Config.h"
#include "velox/common/file/FileSystems.h"
#include "velox/common/memory/Memory.h"
#include "velox/connectors/hive/storage_adapters/s3fs/S3Config.h"
#include "velox/connectors/hive/storage_adapters/s3fs/S3FileSystem.h"
#include "velox/connectors/hive/storage_adapters/s3fs/S3WriteFile.h"

namespace gluten {
namespace {

namespace velox = facebook::velox;
namespace filesystems = facebook::velox::filesystems;

// The AWS SDK cannot be started again once it is shut down, so all tests of this binary share it.
class S3Environment : public testing::Environment {
 public:
  void TearDown() override {
    finalizeGlutenS3FileSystem();
  }
};

const auto* const s3Environment = testing::AddGlobalTestEnvironment(new S3Environment());

TEST(GlutenS3FileSystemTest, registeredFileSystemUsesGlutenSubclass) {
  registerGlutenS3FileSystem();

  auto config = std::make_shared<velox::config::ConfigBase>(std::unordered_map<std::string, std::string>{
      {filesystems::S3Config::baseConfigKey(filesystems::S3Config::Keys::kEndpoint), "http://127.0.0.1:9000"},
      {filesystems::S3Config::baseConfigKey(filesystems::S3Config::Keys::kAccessKey), "access"},
      {filesystems::S3Config::baseConfigKey(filesystems::S3Config::Keys::kSecretKey), "secret"},
      {filesystems::S3Config::baseConfigKey(filesystems::S3Config::Keys::kSSLEnabled), "false"},
      {filesystems::S3Config::baseConfigKey(filesystems::S3Config::Keys::kPathStyleAccess), "true"},
      {filesystems::S3Config::baseConfigKey(filesystems::S3Config::Keys::kIMDSEnabled), "false"}});

  auto fileSystem = filesystems::getFileSystem("s3://gluten-test-bucket/test", config);

  EXPECT_NE(dynamic_cast<GlutenS3FileSystem*>(fileSystem.get()), nullptr);
  EXPECT_EQ(fileSystem->name(), "S3");
}

TEST(GlutenS3FileSystemTest, extractsAsyncUploadConfigs) {
  auto config = std::make_shared<velox::config::ConfigBase>(std::unordered_map<std::string, std::string>{
      {"spark.gluten.velox.s3UploadPartAsync", "true"},
      {"spark.gluten.velox.s3MaxConcurrentUploadNum", "8"},
      {"spark.gluten.velox.s3UploadThreads", "32"}});

  const auto hiveConfig = createHiveConnectorConfig(config, FileSystemType::kS3);

  const std::string prefix = filesystems::S3Config::kS3Prefix;
  EXPECT_EQ(hiveConfig->get<std::string>(prefix + "part-upload-async"), "true");
  EXPECT_EQ(hiveConfig->get<std::string>(prefix + "max-concurrent-upload-num"), "8");
  EXPECT_EQ(hiveConfig->get<std::string>(prefix + "upload-threads"), "32");
}

TEST(GlutenS3FileSystemTest, extractsPerBucketConfigs) {
  using Keys = filesystems::S3Config::Keys;
  auto config = std::make_shared<velox::config::ConfigBase>(std::unordered_map<std::string, std::string>{
      {"spark.hadoop.fs.s3a.bucket.a.endpoint", "http://single:9000"},
      {"spark.hadoop.fs.s3a.bucket.plain-bucket.endpoint", "http://plain:9000"},
      {"spark.hadoop.fs.s3a.bucket.my.data.bucket.endpoint", "http://dotted:9000"},
      {"spark.hadoop.fs.s3a.bucket.my.data.bucket.access.key", "dotted-access"},
      {"spark.hadoop.fs.s3a.bucket.my.data.bucket.endpoint.region", "us-west-2"},
      {"spark.hadoop.fs.s3a.bucket.my.data.bucket.iam.role.session.name", "dotted-session"},
      {"spark.hadoop.fs.s3a.bucket.my.data.bucket.unknown.option", "ignored"},
      // Malformed keys and near matches are ignored too.
      {"spark.hadoop.fs.s3a.bucket.endpoint", "ignored"},
      {"spark.hadoop.fs.s3a.bucket..endpoint", "ignored"},
      {"spark.hadoop.fs.s3a.bucket.myendpoint", "ignored"},
      {"spark.hadoop.fs.s3a.bucket.my.data.bucket.endpoins", "ignored"},
      {"spark.hadoop.fs.s3a.bucket.my.data.bucket.endpoint.", "ignored"},
      {"spark.hadoop.fs.s3a.bucket.my.data.bucket.endpoint.extra", "ignored"}});

  const auto hiveConfig = createHiveConnectorConfig(config, FileSystemType::kS3);

  auto bucketValue = [&](Keys key, std::string_view bucket) {
    return hiveConfig->get<std::string>(filesystems::S3Config::bucketConfigKey(key, bucket));
  };
  EXPECT_EQ(bucketValue(Keys::kEndpoint, "a"), "http://single:9000");
  EXPECT_EQ(bucketValue(Keys::kEndpoint, "plain-bucket"), "http://plain:9000");
  EXPECT_EQ(bucketValue(Keys::kEndpoint, "my.data.bucket"), "http://dotted:9000");
  EXPECT_EQ(bucketValue(Keys::kAccessKey, "my.data.bucket"), "dotted-access");
  EXPECT_EQ(bucketValue(Keys::kEndpointRegion, "my.data.bucket"), "us-west-2");
  EXPECT_EQ(bucketValue(Keys::kIamRoleSessionName, "my.data.bucket"), "dotted-session");

  // Nothing is registered under a bucket name truncated at the first dot.
  EXPECT_FALSE(bucketValue(Keys::kEndpoint, "my").has_value());

  // Only the six recognized options above produce per-bucket Velox configs.
  size_t numBucketConfigs = 0;
  for (const auto& [key, value] : hiveConfig->rawConfigs()) {
    if (key.rfind(filesystems::S3Config::kS3BucketPrefix, 0) == 0) {
      ++numBucketConfigs;
    }
  }
  EXPECT_EQ(numBucketConfigs, 6);
}

constexpr size_t kPartSize = 5 << 20;

// Writes through GlutenS3FileSystem to an S3 server in this process.
class GlutenS3AsyncUploadTest : public testing::Test {
 protected:
  static void SetUpTestSuite() {
    velox::memory::MemoryManager::testingSetInstance(velox::memory::MemoryManager::Options{});
    filesystems::initializeS3("FATAL", "/tmp/gluten-s3-test");
  }

  std::unordered_map<std::string, std::string> baseConfig() {
    return {
        {"s3.endpoint", server_.endpoint()},
        {"s3.aws-access-key", "access"},
        {"s3.aws-secret-key", "secret"},
        {"s3.endpoint.region", "us-east-1"},
        {"s3.ssl.enabled", "false"},
        {"s3.path-style-access", "true"},
        {"s3.aws-imds-enabled", "false"},
        {"s3.min-part-size", "5MB"},
        {"s3.part-upload-async", "true"},
        {"s3.max-concurrent-upload-num", "3"},
        {"s3.upload-threads", "8"}};
  }

  std::unique_ptr<GlutenS3FileSystem> fileSystem(const std::unordered_map<std::string, std::string>& overrides = {}) {
    auto config = baseConfig();
    for (const auto& [key, value] : overrides) {
      config[key] = value;
    }
    return std::make_unique<GlutenS3FileSystem>(
        "bucket", std::make_shared<velox::config::ConfigBase>(std::move(config)));
  }

  std::unique_ptr<velox::WriteFile> open(GlutenS3FileSystem& fs, const std::string& key) {
    filesystems::FileOptions options;
    options.pool = pool_.get();
    return fs.openFileForWrite("s3://bucket/" + key, options);
  }

  // Differs at every offset of a part and between parts, so that a lost, repeated or swapped part shows.
  static std::string content(size_t size, uint32_t seed = 1) {
    std::string data(size, '\0');
    for (size_t i = 0; i < size; ++i) {
      data[i] = static_cast<char>((i * 31 + (i >> 8) * 7 + (i >> 16) * 13 + seed * 101) & 0xff);
    }
    return data;
  }

  static void appendAll(velox::WriteFile& file, std::string_view data, size_t chunkSize) {
    for (size_t i = 0; i < data.size(); i += chunkSize) {
      file.append(data.substr(i, chunkSize));
    }
  }

  void checkWrite(size_t size, size_t chunkSize, const std::vector<size_t>& expectedParts) {
    SCOPED_TRACE(fmt::format("size {}, chunk {}", size, chunkSize));
    const auto key = fmt::format("file-{}-{}", size, chunkSize);
    const auto data = content(size);
    auto fs = fileSystem();
    auto file = open(*fs, key);
    appendAll(*file, data, chunkSize);
    file->flush();
    file->close();
    EXPECT_EQ(file->size(), size);
    EXPECT_TRUE(server_.object("/bucket/" + key) == data);
    EXPECT_EQ(server_.partSizes("/bucket/" + key), expectedParts);
    EXPECT_EQ(pool_->usedBytes(), 0);
  }

  test::FakeMultipartS3Server server_;
  // Children of the default root pool do not track their usage, so the pools checked here have a root of their own.
  std::shared_ptr<velox::memory::MemoryPool> rootPool_{velox::memory::memoryManager()->addRootPool()};
  std::shared_ptr<velox::memory::MemoryPool> pool_{rootPool_->addLeafChild("writer")};
};

TEST_F(GlutenS3AsyncUploadTest, smallFiles) {
  // Up to one part, the file is a single PutObject.
  checkWrite(0, 1, {});
  checkWrite(1, 1, {});
  checkWrite(kPartSize - 1, 1000, {});
  checkWrite(kPartSize, kPartSize, {});
  checkWrite(kPartSize, 4096, {});
  EXPECT_EQ(server_.partsReceived(), 0);
}

TEST_F(GlutenS3AsyncUploadTest, partBoundaries) {
  checkWrite(kPartSize + 1, kPartSize, {kPartSize, 1});
  checkWrite(kPartSize + 1, kPartSize + 1, {kPartSize, 1});
  // The last part is full, not followed by an empty one.
  checkWrite(2 * kPartSize, 2 * kPartSize, {kPartSize, kPartSize});
  checkWrite(2 * kPartSize, kPartSize, {kPartSize, kPartSize});
  checkWrite(2 * kPartSize, 4096, {kPartSize, kPartSize});
  checkWrite(3 * kPartSize - 1, 65537, {kPartSize, kPartSize, kPartSize - 1});
}

TEST_F(GlutenS3AsyncUploadTest, manyPartsOutOfOrder) {
  // Earlier parts of each group take longer, so parts finish out of order.
  server_.onPart([](int number) {
    std::this_thread::sleep_for(std::chrono::milliseconds(number % 3 == 1 ? 60 : 5));
    return 200;
  });
  std::vector<size_t> parts(20, kPartSize);
  parts.push_back(123);
  checkWrite(20 * kPartSize + 123, 1 << 20, parts);
  checkWrite(20 * kPartSize + 123, 7 * kPartSize + 11, parts);
  EXPECT_GT(server_.maxConcurrentParts(), 1);
  EXPECT_LE(server_.maxConcurrentParts(), 3);
}

TEST_F(GlutenS3AsyncUploadTest, boundsBuffersInThePool) {
  server_.onPart([](int) {
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    return 200;
  });
  auto fs = fileSystem();
  auto file = open(*fs, "bounded");
  const auto data = content(1 << 20);
  for (int i = 0; i < 80; ++i) {
    file->append(data);
    // Three parts in flight and the current one. The pool rounds an allocation up a little.
    ASSERT_LE(pool_->usedBytes(), 4 * (kPartSize + 4096));
  }
  EXPECT_GE(pool_->peakBytes(), 4 * kPartSize);
  file->close();
  EXPECT_EQ(pool_->usedBytes(), 0);
}

TEST_F(GlutenS3AsyncUploadTest, failedPartFailsALaterAppend) {
  server_.onPart([](int number) { return number == 2 ? 403 : 200; });
  auto fs = fileSystem();
  auto file = open(*fs, "failed");
  const auto data = content(kPartSize);
  int appends = 0;
  try {
    for (; appends < 100; ++appends) {
      file->append(data);
    }
    FAIL() << "The failed part was not reported";
  } catch (const velox::VeloxException& e) {
    EXPECT_NE(e.message().find("Scripted part failure"), std::string::npos) << e.message();
  }
  // Reported once a slot is needed after the failure, not at the end of the file.
  EXPECT_LE(appends, 8);
  EXPECT_EQ(server_.aborts(), 1);
  EXPECT_EQ(server_.openUploads(), 0);
  EXPECT_EQ(pool_->usedBytes(), 0);
  // Neither call may make the file look written.
  EXPECT_THROW(file->append("x"), velox::VeloxException);
  EXPECT_THROW(file->flush(), velox::VeloxException);
  EXPECT_THROW(file->close(), velox::VeloxException);
  file.reset();
  EXPECT_EQ(server_.aborts(), 1);
  EXPECT_FALSE(server_.hasObject("/bucket/failed"));
}

TEST_F(GlutenS3AsyncUploadTest, failedPartFailsFlush) {
  server_.onPart([](int) { return 403; });
  auto fs = fileSystem();
  auto file = open(*fs, "flush");
  file->append(content(kPartSize + 1));
  auto flushUntilError = [&]() {
    for (int i = 0; i < 500; ++i) {
      file->flush();
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
  };
  EXPECT_THROW(flushUntilError(), velox::VeloxException);
  EXPECT_EQ(server_.aborts(), 1);
  EXPECT_EQ(pool_->usedBytes(), 0);
}

TEST_F(GlutenS3AsyncUploadTest, failedPartFailsClose) {
  // The last part only starts in close().
  server_.onPart([](int number) { return number == 3 ? 403 : 200; });
  auto fs = fileSystem();
  auto file = open(*fs, "close");
  file->append(content(2 * kPartSize + 1));
  EXPECT_THROW(file->close(), velox::VeloxException);
  EXPECT_THROW(file->close(), velox::VeloxException);
  EXPECT_EQ(server_.aborts(), 1);
  EXPECT_EQ(server_.openUploads(), 0);
  EXPECT_FALSE(server_.hasObject("/bucket/close"));
  EXPECT_EQ(pool_->usedBytes(), 0);
}

TEST_F(GlutenS3AsyncUploadTest, destroyedWithoutClose) {
  server_.onPart([](int) {
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    return 200;
  });
  auto fs = fileSystem();
  for (const size_t size : {size_t{10}, 2 * kPartSize + 5}) {
    auto file = open(*fs, "destroyed");
    file->append(content(size));
    file.reset();
    EXPECT_EQ(pool_->usedBytes(), 0);
    EXPECT_EQ(server_.openUploads(), 0);
    EXPECT_FALSE(server_.hasObject("/bucket/destroyed"));
  }
  EXPECT_EQ(server_.aborts(), 1);

  // The client and the threads outlive the file system while a file needs them.
  auto file = open(*fs, "outlives");
  fs.reset();
  const auto data = content(3 * kPartSize);
  file->append(data);
  file->close();
  EXPECT_TRUE(server_.object("/bucket/outlives") == data);
}

TEST_F(GlutenS3AsyncUploadTest, concurrentFiles) {
  // More parts than threads, so files compete for the shared pool.
  auto fs = fileSystem({{"s3.upload-threads", "2"}});
  std::vector<std::thread> writers;
  std::atomic<int> failures{0};
  for (int i = 0; i < 8; ++i) {
    writers.emplace_back([&, i]() {
      try {
        auto pool = rootPool_->addLeafChild(fmt::format("writer-{}", i));
        filesystems::FileOptions options;
        options.pool = pool.get();
        const auto key = fmt::format("concurrent-{}", i);
        const auto data = content(4 * kPartSize + i, i);
        auto file = fs->openFileForWrite("s3://bucket/" + key, options);
        appendAll(*file, data, 300'000 + i);
        file->close();
        if (server_.object("/bucket/" + key) != data || pool->usedBytes() != 0) {
          ++failures;
        }
      } catch (const std::exception& e) {
        LOG(ERROR) << e.what();
        ++failures;
      }
    });
  }
  for (auto& writer : writers) {
    writer.join();
  }
  EXPECT_EQ(failures, 0);
}

TEST_F(GlutenS3AsyncUploadTest, settings) {
  // The writer of Velox uploads one part at a time.
  auto isAsync = [&](const std::unordered_map<std::string, std::string>& overrides) {
    auto config = baseConfig();
    config.erase("s3.part-upload-async");
    for (const auto& [key, value] : overrides) {
      config[key] = value;
    }
    GlutenS3FileSystem fs("bucket", std::make_shared<velox::config::ConfigBase>(std::move(config)));
    auto file = open(fs, "settings");
    return dynamic_cast<filesystems::S3WriteFile*>(file.get()) == nullptr;
  };
  EXPECT_FALSE(isAsync({}));
  EXPECT_FALSE(isAsync({{"s3.part-upload-async", "false"}}));
  EXPECT_TRUE(isAsync({{"s3.part-upload-async", "true"}}));
  EXPECT_TRUE(isAsync({{"hive.s3.part-upload-async", "true"}}));
  EXPECT_TRUE(isAsync({{"s3.bucket.bucket.part-upload-async", "true"}}));
  EXPECT_TRUE(isAsync({{"hive.s3.bucket.bucket.part-upload-async", "true"}}));
  EXPECT_FALSE(isAsync({{"s3.part-upload-async", "true"}, {"s3.bucket.bucket.part-upload-async", "false"}}));
  EXPECT_FALSE(isAsync({{"s3.bucket.other.part-upload-async", "true"}}));
  EXPECT_THROW(
      isAsync({{"s3.part-upload-async", "true"}, {"s3.max-concurrent-upload-num", "0"}}), velox::VeloxException);
}

} // namespace
} // namespace gluten
