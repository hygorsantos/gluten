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

#include <algorithm>
#include <cctype>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <aws/core/Aws.h>
#include <aws/core/auth/AWSCredentialsProviderChain.h>
#include <aws/core/auth/signer/AWSAuthV4Signer.h>
#include <aws/core/client/AdaptiveRetryStrategy.h>
#include <aws/core/client/DefaultRetryStrategy.h>
#include <aws/identity-management/auth/STSAssumeRoleCredentialsProvider.h>
#include <aws/s3/S3Client.h>
#include <aws/s3/model/AbortMultipartUploadRequest.h>
#include <aws/s3/model/CompleteMultipartUploadRequest.h>
#include <aws/s3/model/CompletedMultipartUpload.h>
#include <aws/s3/model/CompletedPart.h>
#include <aws/s3/model/CreateBucketRequest.h>
#include <aws/s3/model/CreateMultipartUploadRequest.h>
#include <aws/s3/model/HeadBucketRequest.h>
#include <aws/s3/model/HeadObjectRequest.h>
#include <aws/s3/model/PutObjectRequest.h>
#include <aws/s3/model/UploadPartRequest.h>
#include <folly/Conv.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/executors/thread_factory/NamedThreadFactory.h>
#include <glog/logging.h>

#include "velox/common/base/StatsReporter.h"
#include "velox/common/config/Config.h"
#include "velox/common/file/File.h"
#include "velox/connectors/hive/storage_adapters/s3fs/S3Config.h"
#include "velox/connectors/hive/storage_adapters/s3fs/S3Counters.h"
#include "velox/connectors/hive/storage_adapters/s3fs/S3Util.h"
#include "velox/dwio/common/DataBuffer.h"

namespace gluten {

namespace velox = facebook::velox;
namespace filesystems = facebook::velox::filesystems;

namespace {

using namespace facebook::velox::filesystems;

constexpr std::string_view kPartUploadAsync{"part-upload-async"};
constexpr std::string_view kPartUploadAsyncLegacy{"uploadPartAsync"};
constexpr std::string_view kMaxConcurrentUploadNum{"max-concurrent-upload-num"};
constexpr std::string_view kUploadThreads{"upload-threads"};
constexpr uint32_t kDefaultMaxConcurrentUploadNum{4};
constexpr uint32_t kDefaultUploadThreads{16};
constexpr const char* kApplicationOctetStream = "application/octet-stream";

std::string baseS3ConfigKey(std::string_view suffix) {
  std::string key(filesystems::S3Config::kS3Prefix);
  key.append(suffix);
  return key;
}

std::string bucketS3ConfigKey(std::string_view bucketName, std::string_view suffix) {
  std::string key(filesystems::S3Config::kS3BucketPrefix);
  key.append(bucketName);
  key.append(".");
  key.append(suffix);
  return key;
}

std::optional<std::string> getS3ConfigValue(
    const std::shared_ptr<const velox::config::ConfigBase>& config,
    std::string_view bucketName,
    std::string_view suffix) {
  // S3Config::configValue also accepts the deprecated "hive.s3." prefix.
  if (auto value = filesystems::S3Config::configValue(*config, bucketS3ConfigKey(bucketName, suffix))) {
    return value;
  }
  return filesystems::S3Config::configValue(*config, baseS3ConfigKey(suffix));
}

std::optional<std::string> getS3ConfigValue(
    const std::shared_ptr<const velox::config::ConfigBase>& config,
    std::string_view bucketName,
    std::string_view suffix,
    std::string_view legacySuffix) {
  auto value = getS3ConfigValue(config, bucketName, suffix);
  if (value.has_value()) {
    return value;
  }
  return getS3ConfigValue(config, bucketName, legacySuffix);
}

uint32_t getUInt32S3Config(
    const std::shared_ptr<const velox::config::ConfigBase>& config,
    std::string_view bucketName,
    std::string_view suffix,
    uint32_t defaultValue) {
  const auto value = getS3ConfigValue(config, bucketName, suffix);
  return value.has_value() ? folly::to<uint32_t>(value.value()) : defaultValue;
}

// Supported values are "Always", "RequestDependent", "Never"(default).
Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy inferPayloadSign(std::string sign) {
  std::transform(sign.begin(), sign.end(), sign.begin(), [](unsigned char c) { return std::toupper(c); });
  if (sign == "ALWAYS") {
    return Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy::Always;
  }
  if (sign == "REQUESTDEPENDENT") {
    return Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy::RequestDependent;
  }
  return Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy::Never;
}

std::optional<std::shared_ptr<Aws::Client::RetryStrategy>> getRetryStrategy(
    const std::shared_ptr<filesystems::S3Config>& s3Config) {
  auto retryMode = s3Config->retryMode();
  auto maxAttempts = s3Config->maxAttempts();
  if (!retryMode.has_value()) {
    return std::nullopt;
  }

  if (retryMode.value() == "standard") {
    if (maxAttempts.has_value()) {
      VELOX_USER_CHECK_GE(
          maxAttempts.value(),
          0,
          "Invalid configuration: specified 'hive.s3.max-attempts' value {} is < 0.",
          maxAttempts.value());
      return std::make_shared<Aws::Client::StandardRetryStrategy>(maxAttempts.value());
    }
    return std::make_shared<Aws::Client::StandardRetryStrategy>();
  }

  if (retryMode.value() == "adaptive") {
    if (maxAttempts.has_value()) {
      VELOX_USER_CHECK_GE(
          maxAttempts.value(),
          0,
          "Invalid configuration: specified 'hive.s3.max-attempts' value {} is < 0.",
          maxAttempts.value());
      return std::make_shared<Aws::Client::AdaptiveRetryStrategy>(maxAttempts.value());
    }
    return std::make_shared<Aws::Client::AdaptiveRetryStrategy>();
  }

  if (retryMode.value() == "legacy") {
    if (maxAttempts.has_value()) {
      VELOX_USER_CHECK_GE(
          maxAttempts.value(),
          0,
          "Invalid configuration: specified 'hive.s3.max-attempts' value {} is < 0.",
          maxAttempts.value());
      return std::make_shared<Aws::Client::DefaultRetryStrategy>(maxAttempts.value());
    }
    return std::make_shared<Aws::Client::DefaultRetryStrategy>();
  }

  VELOX_USER_FAIL("Invalid retry mode for S3: {}", retryMode.value());
  return std::nullopt;
}

std::shared_ptr<Aws::Auth::AWSCredentialsProvider> getCredentialsProvider(const filesystems::S3Config& s3Config) {
  VELOX_USER_CHECK(
      !s3Config.credentialsProvider().has_value(),
      "Gluten async S3 multipart upload does not support custom AWS credentials providers yet.");

  auto accessKey = s3Config.accessKey();
  auto secretKey = s3Config.secretKey();
  const auto iamRole = s3Config.iamRole();

  int keyCount = accessKey.has_value() + secretKey.has_value();
  VELOX_USER_CHECK(keyCount != 1, "Invalid configuration: both access key and secret key must be specified");

  int configCount =
      (accessKey.has_value() && secretKey.has_value()) + iamRole.has_value() + s3Config.useInstanceCredentials();
  VELOX_USER_CHECK(
      configCount <= 1,
      "Invalid configuration: specify only one among 'access/secret keys', 'use instance credentials', 'IAM role'");

  if (accessKey.has_value() && secretKey.has_value()) {
    return std::make_shared<Aws::Auth::SimpleAWSCredentialsProvider>(
        filesystems::awsString(accessKey.value()), filesystems::awsString(secretKey.value()));
  }

  if (s3Config.useInstanceCredentials()) {
    return std::make_shared<Aws::Auth::DefaultAWSCredentialsProviderChain>();
  }

  if (iamRole.has_value()) {
    return std::make_shared<Aws::Auth::STSAssumeRoleCredentialsProvider>(
        filesystems::awsString(iamRole.value()), filesystems::awsString(s3Config.iamRoleSessionName()));
  }

  return std::make_shared<Aws::Auth::DefaultAWSCredentialsProviderChain>();
}

std::shared_ptr<Aws::S3::S3Client> createWriteClient(const std::shared_ptr<filesystems::S3Config>& s3Config) {
  Aws::Client::ClientConfigurationInitValues initValues;
  initValues.shouldDisableIMDS = !s3Config->useIMDS();
  Aws::S3::S3ClientConfiguration clientConfig(initValues);
  clientConfig.checksumConfig.requestChecksumCalculation = Aws::Client::RequestChecksumCalculation::WHEN_REQUIRED;
  clientConfig.checksumConfig.responseChecksumValidation = Aws::Client::ResponseChecksumValidation::WHEN_REQUIRED;

  if (s3Config->endpoint().has_value()) {
    clientConfig.endpointOverride = s3Config->endpoint().value();
  }
  if (s3Config->endpointRegion().has_value()) {
    clientConfig.region = s3Config->endpointRegion().value();
  }
  if (s3Config->useProxyFromEnv()) {
    auto proxyConfig =
        filesystems::S3ProxyConfigurationBuilder(s3Config->endpoint().has_value() ? s3Config->endpoint().value() : "")
            .useSsl(s3Config->useSSL())
            .build();
    if (proxyConfig.has_value()) {
      clientConfig.proxyScheme = Aws::Http::SchemeMapper::FromString(proxyConfig.value().scheme().c_str());
      clientConfig.proxyHost = filesystems::awsString(proxyConfig.value().host());
      clientConfig.proxyPort = proxyConfig.value().port();
      clientConfig.proxyUserName = filesystems::awsString(proxyConfig.value().username());
      clientConfig.proxyPassword = filesystems::awsString(proxyConfig.value().password());
    }
  }

  clientConfig.scheme = s3Config->useSSL() ? Aws::Http::Scheme::HTTPS : Aws::Http::Scheme::HTTP;

  if (s3Config->connectTimeout().has_value()) {
    clientConfig.connectTimeoutMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                        velox::config::toDuration(s3Config->connectTimeout().value()))
                                        .count();
  }
  if (s3Config->socketTimeout().has_value()) {
    clientConfig.requestTimeoutMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                        velox::config::toDuration(s3Config->socketTimeout().value()))
                                        .count();
  }
  if (s3Config->maxConnections().has_value()) {
    clientConfig.maxConnections = s3Config->maxConnections().value();
  }

  auto retryStrategy = getRetryStrategy(s3Config);
  if (retryStrategy.has_value()) {
    clientConfig.retryStrategy = retryStrategy.value();
  }

  clientConfig.useVirtualAddressing = s3Config->useVirtualAddressing();
  clientConfig.payloadSigningPolicy = inferPayloadSign(s3Config->payloadSigningPolicy());

  return std::make_shared<Aws::S3::S3Client>(
      getCredentialsProvider(*s3Config), nullptr /* endpointProvider */, clientConfig);
}

std::shared_ptr<folly::CPUThreadPoolExecutor> createUploadThreadPool(uint32_t uploadThreads) {
  return std::make_shared<folly::CPUThreadPoolExecutor>(
      uploadThreads, std::make_shared<folly::NamedThreadFactory>("s3-upload-thread"));
}

// Uploads the parts of a multipart upload on a shared thread pool. All public methods are called by one thread, the
// writer. Upload threads only read the buffer of their part and set its outcome under 'mutex_', so buffers are
// allocated from and returned to 'pool_' by the writer alone.
class GlutenS3WriteFile : public velox::WriteFile {
 public:
  GlutenS3WriteFile(
      std::string_view path,
      std::shared_ptr<Aws::S3::S3Client> client,
      velox::memory::MemoryPool* pool,
      size_t minPartSize,
      uint32_t maxConcurrentUploadNum,
      std::shared_ptr<folly::CPUThreadPoolExecutor> uploadThreadPool)
      : client_(std::move(client)),
        pool_(pool),
        minPartSize_(minPartSize),
        maxConcurrentUploadNum_(maxConcurrentUploadNum),
        uploadThreadPool_(std::move(uploadThreadPool)) {
    VELOX_CHECK_NOT_NULL(client_);
    VELOX_CHECK_NOT_NULL(pool_);
    VELOX_CHECK_NOT_NULL(uploadThreadPool_);
    filesystems::getBucketAndKeyFromPath(path, bucket_, key_);
    currentPart_ = newPartBuffer();
    ensureObjectDoesNotExist();
    createBucketIfMissing();
  }

  ~GlutenS3WriteFile() override {
    // The upload threads use this object, so they must finish first.
    waitForUploads();
    abortMultipartUpload();
  }

  void append(std::string_view data) override {
    checkWritable();
    try {
      throwIfUploadFailed();
      fileSize_ += data.size();
      while (!data.empty()) {
        // Upload a full part only when more data follows, so that the part left for close() is never empty.
        if (currentPart_->size() == minPartSize_) {
          submitCurrentPart(false);
        }
        const auto size = std::min<size_t>(data.size(), minPartSize_ - currentPart_->size());
        currentPart_->unsafeAppend(data.data(), size);
        data.remove_prefix(size);
      }
    } catch (...) {
      fail(std::current_exception());
      throw;
    }
  }

  // Does not wait for uploads, but reports the ones that have failed.
  void flush() override {
    checkWritable();
    try {
      throwIfUploadFailed();
    } catch (...) {
      fail(std::current_exception());
      throw;
    }
  }

  void close() override {
    // A failed file never looks closed: FileSink closes a sink it destroys, even after an append failed.
    if (error_) {
      std::rethrow_exception(error_);
    }
    if (closed_) {
      return;
    }
    try {
      if (partNumber_ == 0) {
        putObjectRequest();
      } else {
        RECORD_METRIC_VALUE(filesystems::kMetricS3StartedUploads);
        submitCurrentPart(true);
        waitForUploads();
        throwIfUploadFailed();
        completeMultipartUpload();
      }
    } catch (...) {
      fail(std::current_exception());
      throw;
    }
    closed_ = true;
    releaseBuffers();
  }

  uint64_t size() const override {
    return fileSize_;
  }

 private:
  using PartBuffer = velox::dwio::common::DataBuffer<char>;

  // A part handed to the upload threads. 'done', 'result' and 'error' are guarded by 'mutex_'.
  struct InFlightPart {
    int64_t number;
    std::unique_ptr<PartBuffer> data;
    bool done{false};
    Aws::S3::Model::CompletedPart result;
    std::exception_ptr error;
  };

  void checkWritable() const {
    if (error_) {
      std::rethrow_exception(error_);
    }
    VELOX_CHECK(!closed_, "File is closed");
  }

  std::unique_ptr<PartBuffer> newPartBuffer() {
    auto buffer = std::make_unique<PartBuffer>(*pool_);
    buffer->reserve(minPartSize_);
    return buffer;
  }

  // Requires that no upload is running.
  void releaseBuffers() {
    inFlightParts_.clear();
    currentPart_.reset();
    spareBuffers_.clear();
  }

  // Makes 'error' the outcome of this file and releases everything it holds.
  void fail(std::exception_ptr error) noexcept {
    error_ = std::move(error);
    waitForUploads();
    abortMultipartUpload();
    releaseBuffers();
  }

  bool multipartUploadInProgress() const {
    return !uploadId_.empty() && !multipartUploadCompleted_ && !multipartUploadAborted_;
  }

  void ensureObjectDoesNotExist() {
    Aws::S3::Model::HeadObjectRequest request;
    request.SetBucket(filesystems::awsString(bucket_));
    request.SetKey(filesystems::awsString(key_));
    RECORD_METRIC_VALUE(filesystems::kMetricS3MetadataCalls);
    auto objectMetadata = client_->HeadObject(request);
    if (!objectMetadata.IsSuccess()) {
      RECORD_METRIC_VALUE(filesystems::kMetricS3GetMetadataErrors);
    }
    RECORD_METRIC_VALUE(filesystems::kMetricS3GetObjectRetries, objectMetadata.GetRetryCount());
    VELOX_CHECK(!objectMetadata.IsSuccess(), "S3 object already exists: bucket={}, key={}", bucket_, key_);
  }

  void createBucketIfMissing() {
    Aws::S3::Model::HeadBucketRequest request;
    request.SetBucket(filesystems::awsString(bucket_));
    auto bucketMetadata = client_->HeadBucket(request);
    if (bucketMetadata.IsSuccess()) {
      return;
    }

    Aws::S3::Model::CreateBucketRequest createRequest;
    createRequest.SetBucket(filesystems::awsString(bucket_));
    auto outcome = client_->CreateBucket(createRequest);
    VELOX_CHECK_AWS_OUTCOME(outcome, "Failed to create S3 bucket", bucket_, "");
  }

  void createMultipartUploadRequest() {
    Aws::S3::Model::CreateMultipartUploadRequest request;
    request.SetBucket(filesystems::awsString(bucket_));
    request.SetKey(filesystems::awsString(key_));
    request.SetContentType(kApplicationOctetStream);
    auto outcome = client_->CreateMultipartUpload(request);
    VELOX_CHECK_AWS_OUTCOME(outcome, "Failed initiating multiple part upload", bucket_, key_);
    uploadId_ = outcome.GetResult().GetUploadId();
  }

  void putObjectRequest() {
    Aws::S3::Model::PutObjectRequest request;
    request.SetBucket(filesystems::awsString(bucket_));
    request.SetKey(filesystems::awsString(key_));
    request.SetContentType(kApplicationOctetStream);
    request.SetContentLength(currentPart_->size());
    request.SetBody(std::make_shared<filesystems::StringViewStream>(currentPart_->data(), currentPart_->size()));
    RECORD_METRIC_VALUE(filesystems::kMetricS3StartedUploads);
    auto outcome = client_->PutObject(request);
    if (outcome.IsSuccess()) {
      RECORD_METRIC_VALUE(filesystems::kMetricS3SuccessfulUploads);
    } else {
      RECORD_METRIC_VALUE(filesystems::kMetricS3FailedUploads);
    }
    VELOX_CHECK_AWS_OUTCOME(outcome, "Failed single object upload", bucket_, key_);
  }

  void completeMultipartUpload() {
    VELOX_CHECK_EQ(partNumber_, completedParts_.size());
    // Parts finish in any order, but S3 wants them listed in ascending order.
    std::sort(completedParts_.begin(), completedParts_.end(), [](const auto& left, const auto& right) {
      return left.GetPartNumber() < right.GetPartNumber();
    });
    Aws::S3::Model::CompletedMultipartUpload completedUpload;
    completedUpload.SetParts(completedParts_);
    Aws::S3::Model::CompleteMultipartUploadRequest request;
    request.SetBucket(filesystems::awsString(bucket_));
    request.SetKey(filesystems::awsString(key_));
    request.SetUploadId(uploadId_);
    request.SetMultipartUpload(std::move(completedUpload));

    auto outcome = client_->CompleteMultipartUpload(request);
    if (outcome.IsSuccess()) {
      RECORD_METRIC_VALUE(filesystems::kMetricS3SuccessfulUploads);
    } else {
      RECORD_METRIC_VALUE(filesystems::kMetricS3FailedUploads);
    }
    VELOX_CHECK_AWS_OUTCOME(outcome, "Failed to complete multiple part upload", bucket_, key_);
    multipartUploadCompleted_ = true;
  }

  void abortMultipartUpload() noexcept {
    if (!multipartUploadInProgress()) {
      return;
    }

    try {
      Aws::S3::Model::AbortMultipartUploadRequest request;
      request.SetBucket(filesystems::awsString(bucket_));
      request.SetKey(filesystems::awsString(key_));
      request.SetUploadId(uploadId_);

      auto outcome = client_->AbortMultipartUpload(request);
      if (outcome.IsSuccess()) {
        multipartUploadAborted_ = true;
        return;
      }

      const auto& error = outcome.GetError();
      LOG(ERROR) << "Failed to abort S3 multipart upload: bucket=" << bucket_ << ", key=" << key_
                 << ", uploadId=" << uploadId_ << ", message=" << error.GetMessage();
    } catch (const std::exception& e) {
      LOG(ERROR) << "Failed to abort S3 multipart upload: " << e.what();
    } catch (...) {
      LOG(ERROR) << "Failed to abort S3 multipart upload.";
    }
  }

  // Hands 'currentPart_' to the upload threads. Waits while 'maxConcurrentUploadNum_' parts are in flight, which bounds
  // the buffers of a file to one more than that.
  void submitCurrentPart(bool isLast) {
    if (partNumber_ == 0) {
      createMultipartUploadRequest();
    }
    {
      std::unique_lock<std::mutex> lock(mutex_);
      partDone_.wait(lock, [this]() { return inFlightParts_.size() < maxConcurrentUploadNum_ || anyPartDone(); });
      collectDoneParts();
    }
    throwIfUploadFailed();

    std::unique_ptr<PartBuffer> nextPart;
    if (!isLast) {
      if (spareBuffers_.empty()) {
        nextPart = newPartBuffer();
      } else {
        nextPart = std::move(spareBuffers_.back());
        spareBuffers_.pop_back();
      }
    }

    auto part = std::make_unique<InFlightPart>();
    part->number = partNumber_ + 1;
    part->data = std::move(currentPart_);
    currentPart_ = std::move(nextPart);
    auto* partToUpload = part.get();
    inFlightParts_.push_back(std::move(part));
    try {
      uploadThreadPool_->add([this, partToUpload]() { runUpload(*partToUpload); });
    } catch (...) {
      // Nothing will run for this part, so nothing may wait for it.
      inFlightParts_.pop_back();
      throw;
    }
    ++partNumber_;
  }

  // Runs on an upload thread. The writer waits for 'done' before it frees 'part' or this object.
  void runUpload(InFlightPart& part) noexcept {
    Aws::S3::Model::CompletedPart result;
    std::exception_ptr error;
    try {
      result = uploadPart(part.number, {part.data->data(), part.data->size()});
    } catch (...) {
      error = std::current_exception();
    }
    // Notify under the lock: the writer may destroy this object as soon as it can take it.
    std::lock_guard<std::mutex> lock(mutex_);
    part.result = std::move(result);
    part.error = std::move(error);
    part.done = true;
    partDone_.notify_one();
  }

  // Requires 'mutex_'.
  bool anyPartDone() const {
    return std::any_of(inFlightParts_.begin(), inFlightParts_.end(), [](const auto& part) { return part->done; });
  }

  // Takes the outcome and the buffer of every finished part. Requires 'mutex_'.
  void collectDoneParts() {
    for (auto it = inFlightParts_.begin(); it != inFlightParts_.end();) {
      auto& part = **it;
      if (!part.done) {
        ++it;
        continue;
      }
      if (!part.error) {
        completedParts_.push_back(std::move(part.result));
      } else if (!uploadError_) {
        uploadError_ = part.error;
      }
      part.data->resize(0);
      spareBuffers_.push_back(std::move(part.data));
      it = inFlightParts_.erase(it);
    }
  }

  void throwIfUploadFailed() {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      collectDoneParts();
    }
    if (uploadError_) {
      std::rethrow_exception(uploadError_);
    }
  }

  void waitForUploads() noexcept {
    std::unique_lock<std::mutex> lock(mutex_);
    partDone_.wait(lock, [this]() {
      return std::all_of(inFlightParts_.begin(), inFlightParts_.end(), [](const auto& part) { return part->done; });
    });
  }

  Aws::S3::Model::CompletedPart uploadPart(int64_t partNumber, std::string_view part) {
    Aws::S3::Model::UploadPartRequest request;
    request.SetBucket(filesystems::awsString(bucket_));
    request.SetKey(filesystems::awsString(key_));
    request.SetUploadId(uploadId_);
    request.SetPartNumber(partNumber);
    request.SetContentLength(part.size());
    request.SetBody(std::make_shared<filesystems::StringViewStream>(part.data(), part.size()));
    auto outcome = client_->UploadPart(request);
    VELOX_CHECK_AWS_OUTCOME(outcome, "Failed to upload", bucket_, key_);

    auto result = outcome.GetResult();
    Aws::S3::Model::CompletedPart completedPart;
    completedPart.SetPartNumber(partNumber);
    completedPart.SetETag(result.GetETag());
    if (!result.GetChecksumCRC32().empty()) {
      completedPart.SetChecksumCRC32(result.GetChecksumCRC32());
    }
    return completedPart;
  }

  const std::shared_ptr<Aws::S3::S3Client> client_;
  velox::memory::MemoryPool* const pool_;
  const size_t minPartSize_;
  const uint32_t maxConcurrentUploadNum_;
  const std::shared_ptr<folly::CPUThreadPoolExecutor> uploadThreadPool_;
  std::string bucket_;
  std::string key_;
  uint64_t fileSize_{0};
  bool closed_{false};
  // Set once an append, flush or close has failed. Every later call reports it again.
  std::exception_ptr error_;

  Aws::String uploadId_;
  bool multipartUploadCompleted_{false};
  bool multipartUploadAborted_{false};
  // Number of the last part submitted.
  int64_t partNumber_{0};
  Aws::Vector<Aws::S3::Model::CompletedPart> completedParts_;
  // First error of an upload thread.
  std::exception_ptr uploadError_;

  std::unique_ptr<PartBuffer> currentPart_;
  // Buffers of finished parts, reused for the next ones.
  std::vector<std::unique_ptr<PartBuffer>> spareBuffers_;

  std::mutex mutex_;
  std::condition_variable partDone_;
  // Only the writer changes the list.
  std::vector<std::unique_ptr<InFlightPart>> inFlightParts_;
};

std::shared_ptr<filesystems::FileSystem> glutenS3FileSystemFactory(
    std::string_view bucketName,
    std::shared_ptr<const velox::config::ConfigBase> config) {
  return std::make_shared<GlutenS3FileSystem>(bucketName, config);
}

} // namespace

GlutenS3FileSystem::GlutenS3FileSystem(
    std::string_view bucketName,
    const std::shared_ptr<const velox::config::ConfigBase>& config)
    : S3FileSystem(bucketName, config),
      bucketName_(bucketName),
      s3Config_(std::make_shared<filesystems::S3Config>(bucketName, config)) {
  if (uploadPartAsync()) {
    writeClient_ = createWriteClient(s3Config_);
  }
}

bool GlutenS3FileSystem::uploadPartAsync() const {
  auto value = getS3ConfigValue(config_, bucketName_, kPartUploadAsync, kPartUploadAsyncLegacy);
  return value.has_value() && folly::to<bool>(value.value());
}

std::shared_ptr<folly::CPUThreadPoolExecutor> GlutenS3FileSystem::uploadThreadPool(uint32_t uploadThreads) {
  std::lock_guard<std::mutex> l(uploadThreadPoolMutex_);
  if (!uploadThreadPool_) {
    uploadThreadPool_ = createUploadThreadPool(uploadThreads);
  }
  return uploadThreadPool_;
}

std::shared_ptr<Aws::S3::S3Client> GlutenS3FileSystem::writeClient() {
  std::lock_guard<std::mutex> l(writeClientMutex_);
  if (!writeClient_) {
    writeClient_ = createWriteClient(s3Config_);
  }
  return writeClient_;
}

std::unique_ptr<velox::WriteFile> GlutenS3FileSystem::openFileForWrite(
    std::string_view s3Path,
    const filesystems::FileOptions& options) {
  if (!uploadPartAsync()) {
    return filesystems::S3FileSystem::openFileForWrite(s3Path, options);
  }

  VELOX_CHECK_NOT_NULL(options.pool);
  const auto maxConcurrentUploadNum =
      getUInt32S3Config(config_, bucketName_, kMaxConcurrentUploadNum, kDefaultMaxConcurrentUploadNum);
  const auto uploadThreads = getUInt32S3Config(config_, bucketName_, kUploadThreads, kDefaultUploadThreads);
  VELOX_USER_CHECK_GT(
      maxConcurrentUploadNum, 0, "The s3.max-concurrent-upload-num S3 configuration must be greater than 0.");
  VELOX_USER_CHECK_GT(uploadThreads, 0, "The s3.upload-threads S3 configuration must be greater than 0.");

  const auto path = filesystems::getPath(s3Path);
  return std::make_unique<GlutenS3WriteFile>(
      path,
      writeClient(),
      options.pool,
      s3Config_->minPartSize(),
      maxConcurrentUploadNum,
      uploadThreadPool(uploadThreads));
}

void registerGlutenS3FileSystem(filesystems::CacheKeyFn cacheKeyFunc) {
  filesystems::registerS3FileSystem(std::move(cacheKeyFunc), glutenS3FileSystemFactory);
}

void finalizeGlutenS3FileSystem() {
  filesystems::finalizeS3FileSystem();
}

} // namespace gluten
