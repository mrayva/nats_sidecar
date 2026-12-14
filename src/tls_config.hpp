#pragma once

#include <optional>
#include <stdexcept>
#include <string>

#include <nats_asio/interface.hpp>

#include "config.hpp"

namespace sidecar {

struct tls_config_error : std::runtime_error {
    using std::runtime_error::runtime_error;
};

// Builds nats_asio's TLS settings from --tls-cert/--tls-key/--tls-ca (or the tls_* config keys),
// which are file PATHS: nats_asio wants the PEM contents, so the files are read here. TLS is on
// when any of the three is set - a CA alone verifies the server without a client certificate.
// A certificate needs its key and vice versa. Returns nullopt (plain TCP) when none is set;
// throws tls_config_error for a file that can't be read or an incomplete cert/key pair.
std::optional<nats_asio::ssl_config> make_ssl_config(const config& cfg);

} // namespace sidecar
