set -euo pipefail
umask 077
root=${KAFKA_SECURE_DIR:-.kafka-secure}
target="$root/registry-tls"
roles=(guild-consumer guild-outbox analytics collector publisher)

if [[ -d $target ]]; then
    for name in envoy "${roles[@]}"; do
        dir="$target/$name"
        cmp "$target/ca.pem" "$dir/ca.pem"
        openssl verify -x509_strict -CAfile "$dir/ca.pem" "$dir/cert.pem"
        [[ $(openssl x509 -in "$dir/cert.pem" -pubkey -noout) == "$(openssl pkey -in "$dir/key.pem" -pubout)" ]]
        if [[ $name == envoy ]]; then
            openssl verify -purpose sslserver -verify_hostname registry-secure -CAfile "$dir/ca.pem" "$dir/cert.pem"
        else
            openssl x509 -in "$dir/cert.pem" -noout -ext subjectAltName | grep -Eq "^[[:space:]]*URI:spiffe://discord[.]local/registry/$name$"
        fi
    done
    exit 0
fi

stage=$(mktemp -d "$root/.registry-tls.XXXXXX")
trap 'rm -rf "$stage"' EXIT
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 365 -sha256 \
    -subj /CN=discord-registry-local-ca -addext subjectKeyIdentifier=hash \
    -addext basicConstraints=critical,CA:TRUE,pathlen:0 -addext keyUsage=critical,keyCertSign,cRLSign \
    -keyout "$stage/ca.key" -out "$stage/ca.pem"

for name in envoy "${roles[@]}"; do
    dir="$stage/$name"
    mkdir "$dir"
    cp "$stage/ca.pem" "$dir/ca.pem"
    purpose=clientAuth
    san="URI:spiffe://discord.local/registry/$name"
    if [[ $name == envoy ]]; then
        purpose=serverAuth
        san=DNS:registry-secure,DNS:localhost,IP:127.0.0.1
    fi
    openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
        -subj "/CN=$name" -keyout "$dir/key.pem" -out "$stage/request.csr"
    printf '%s\n' "subjectAltName=$san" "extendedKeyUsage=$purpose" 'subjectKeyIdentifier=hash' \
        'authorityKeyIdentifier=keyid:always' 'basicConstraints=critical,CA:FALSE' \
        'keyUsage=critical,digitalSignature' > "$stage/extensions"
    openssl x509 -req -in "$stage/request.csr" -CA "$stage/ca.pem" -CAkey "$stage/ca.key" \
        -set_serial "0x$(openssl rand -hex 16)" -days 90 -sha256 -extfile "$stage/extensions" -out "$dir/cert.pem"
done
rm "$stage/request.csr" "$stage/extensions"
mv "$stage" "$target"
