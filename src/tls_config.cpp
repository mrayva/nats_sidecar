#include "tls_config.hpp"

#include <fstream>
#include <iterator>

namespace sidecar {

namespace {

std::string read_pem_file(const std::string& path, const char* what) {
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        throw tls_config_error(std::string("cannot read TLS ") + what + " file '" + path + "'");
    }
    std::string contents((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
    if (contents.empty()) {
        throw tls_config_error(std::string("TLS ") + what + " file '" + path + "' is empty");
    }
    return contents;
}

} // namespace

std::optional<nats_asio::ssl_config> make_ssl_config(const config& cfg) {
    if (cfg.tls_cert.empty() && cfg.tls_key.empty() && cfg.tls_ca.empty()) {
        return std::nullopt;
    }
    if (cfg.tls_cert.empty() != cfg.tls_key.empty()) {
        throw tls_config_error("a TLS client certificate and its key must be given together "
                               "(tls_cert / tls_key)");
    }

    nats_asio::ssl_config sc;
    if (!cfg.tls_cert.empty()) {
        sc.cert = read_pem_file(cfg.tls_cert, "certificate");
        sc.key = read_pem_file(cfg.tls_key, "key");
    }
    if (!cfg.tls_ca.empty()) {
        sc.ca = read_pem_file(cfg.tls_ca, "CA");
    }
    // With no CA given, nats_asio verifies against the system trust store.
    sc.verify = true;
    return sc;
}

} // namespace sidecar
