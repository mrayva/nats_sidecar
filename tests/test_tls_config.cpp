#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <string>

#include "tls_config.hpp"

namespace {

namespace fs = std::filesystem;

class TlsConfigTest : public ::testing::Test {
protected:
    void SetUp() override {
        dir_ = fs::temp_directory_path() /
               ("sidecar_tls_config_" + std::to_string(::testing::UnitTest::GetInstance()->random_seed()) +
                "_" + ::testing::UnitTest::GetInstance()->current_test_info()->name());
        fs::create_directories(dir_);
    }
    void TearDown() override { fs::remove_all(dir_); }

    std::string write(const std::string& name, const std::string& contents) {
        auto path = dir_ / name;
        std::ofstream(path, std::ios::binary) << contents;
        return path.string();
    }

    fs::path dir_;
};

} // namespace

TEST_F(TlsConfigTest, NoTlsOptionsMeansPlainTcp) {
    sidecar::config cfg;
    EXPECT_FALSE(sidecar::make_ssl_config(cfg).has_value());
}

// The options are paths; nats_asio needs the PEM contents. They used to be passed through
// unchanged, so the "certificate" handed to OpenSSL was the path string.
TEST_F(TlsConfigTest, ReadsFileContentsNotPaths) {
    sidecar::config cfg;
    cfg.tls_cert = write("cert.pem", "CERT-PEM");
    cfg.tls_key = write("key.pem", "KEY-PEM");
    cfg.tls_ca = write("ca.pem", "CA-PEM");
    auto sc = sidecar::make_ssl_config(cfg);
    ASSERT_TRUE(sc.has_value());
    EXPECT_EQ(sc->cert, "CERT-PEM");
    EXPECT_EQ(sc->key, "KEY-PEM");
    EXPECT_EQ(sc->ca, "CA-PEM");
    EXPECT_TRUE(sc->verify);
}

// Server-verified TLS without a client certificate used to be impossible: TLS was only enabled
// when tls_cert was set.
TEST_F(TlsConfigTest, CaAloneEnablesTls) {
    sidecar::config cfg;
    cfg.tls_ca = write("ca.pem", "CA-PEM");
    auto sc = sidecar::make_ssl_config(cfg);
    ASSERT_TRUE(sc.has_value());
    EXPECT_TRUE(sc->cert.empty());
    EXPECT_TRUE(sc->key.empty());
    EXPECT_EQ(sc->ca, "CA-PEM");
}

TEST_F(TlsConfigTest, CertWithoutKeyIsRejected) {
    sidecar::config cfg;
    cfg.tls_cert = write("cert.pem", "CERT-PEM");
    EXPECT_THROW(sidecar::make_ssl_config(cfg), sidecar::tls_config_error);

    sidecar::config key_only;
    key_only.tls_key = write("key.pem", "KEY-PEM");
    EXPECT_THROW(sidecar::make_ssl_config(key_only), sidecar::tls_config_error);
}

TEST_F(TlsConfigTest, UnreadableOrEmptyFileIsRejectedWithItsPath) {
    sidecar::config cfg;
    cfg.tls_ca = (dir_ / "missing.pem").string();
    try {
        (void)sidecar::make_ssl_config(cfg);
        FAIL() << "expected tls_config_error";
    } catch (const sidecar::tls_config_error& e) {
        EXPECT_NE(std::string(e.what()).find("missing.pem"), std::string::npos) << e.what();
    }

    sidecar::config empty;
    empty.tls_ca = write("empty.pem", "");
    EXPECT_THROW(sidecar::make_ssl_config(empty), sidecar::tls_config_error);
}
