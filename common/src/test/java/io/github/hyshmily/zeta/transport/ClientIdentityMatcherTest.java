/*
 * Copyright 2026 Hyshmily. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.hyshmily.zeta.transport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.math.BigInteger;
import java.security.Principal;
import java.security.PublicKey;
import java.security.cert.CertificateEncodingException;
import java.security.cert.CertificateExpiredException;
import java.security.cert.CertificateNotYetValidException;
import java.security.cert.CertificateParsingException;
import java.security.cert.X509Certificate;
import java.util.Date;
import java.util.List;
import java.util.Set;
import javax.security.auth.x500.X500Principal;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link ClientIdentityMatcher} SAN/CN/IPv6 matching and pattern grammar. */
@ZetaUnitTest
class ClientIdentityMatcherTest {

  @Test
  void matchesDnsUriCnEmailIpv4Ipv6AndRfc6125SubjectCnFallback() {
    assertThat(ClientIdentityMatcher.compile(List.of()).isEmpty()).isTrue();
    assertThat(ClientIdentityMatcher.compile(List.of()).matches(null)).isTrue();
    assertThatThrownBy(() -> ClientIdentityMatcher.compile(List.of("uri:*"))).isInstanceOf(IllegalStateException.class);

    // dns: matches only DNS SAN (ASCII case-insensitive, single-label leading wildcard).
    ClientIdentityMatcher dns = ClientIdentityMatcher.compile(
      List.of("dns:*.orders.svc.cluster.local", "DNS:exact.orders.svc")
    );
    assertThat(dns.matches(null)).isFalse();
    assertThat(dns.matches(stubCert("CN=exact.orders.svc", List.of(), false))).isFalse();
    assertThat(dns.matches(stubCert("CN=x", List.of(List.of(2, "POD-1.ORDERS.SVC.CLUSTER.LOCAL")), false))).isTrue();
    assertThat(dns.matches(stubCert("CN=x", List.of(List.of(2, "a.b.orders.svc.cluster.local")), false))).isFalse();
    assertThat(dns.matches(stubCert("CN=x", List.of(List.of(2, "orders.svc.cluster.local")), false))).isFalse();
    assertThat(dns.matches(stubCert("CN=x", List.of(List.of(2, ".orders.svc.cluster.local")), false))).isFalse();
    assertThat(dns.matches(stubCert("CN=x", List.of(List.of(2, "exact.orders.svc")), false))).isTrue();
    assertThat(dns.matches(stubCert("CN=x", List.of(List.of(6, "exact.orders.svc")), false))).isFalse();
    assertThat(dns.matches(stubCert("CN=x", List.of(List.of(2, "exact.orders.svc")), true))).isFalse();

    // uri: matches only URI SAN with exact case sensitivity.
    ClientIdentityMatcher uri = ClientIdentityMatcher.compile(List.of("uri:spiffe://cluster.local/ns/orders/sa/app"));
    assertThat(
      uri.matches(stubCert("CN=x", List.of(List.of(6, "spiffe://cluster.local/ns/orders/sa/app")), false))
    ).isTrue();
    assertThat(
      uri.matches(stubCert("CN=x", List.of(List.of(6, "SPIFFE://cluster.local/ns/orders/sa/app")), false))
    ).isFalse();
    assertThat(
      uri.matches(stubCert("CN=x", List.of(List.of(2, "spiffe://cluster.local/ns/orders/sa/app")), false))
    ).isFalse();

    // cn: matches escaped and multi-RDN Subject CN even when DNS or URI SAN is present.
    ClientIdentityMatcher cn = ClientIdentityMatcher.compile(List.of("cn:orders,primary", "CN:svc-a"));
    assertThat(cn.matches(stubCert("CN=orders\\,primary,O=Zeta", List.of(List.of(2, "other.svc")), false))).isTrue();
    assertThat(cn.matches(stubCert("CN=svc-a+OU=edge,O=Zeta", List.of(List.of(6, "spiffe://other")), false))).isTrue();
    assertThat(cn.matches(stubCert("CN=orders,O=Zeta", List.of(), false))).isFalse();

    // Unprefixed rules match DNS, URI, Email, IPv4, IPv6 (compressed/expanded), and RFC 6125 CN fallback.
    ClientIdentityMatcher unprefixed = ClientIdentityMatcher.compile(
      List.of(
        "*.legacy.svc",
        "app@example.com",
        "10.0.0.7",
        "::1",
        "2001:db8::a",
        "::ffff:10.0.0.8",
        "spiffe://mesh/orders",
        "zeta-test-app"
      )
    );
    assertThat(unprefixed.matches(stubCert("CN=zeta-test-app", List.of(), false))).isTrue();
    assertThat(
      unprefixed.matches(stubCert("CN=zeta-test-app", List.of(List.of(1, "other@example.com")), false))
    ).isTrue();
    assertThat(unprefixed.matches(stubCert("CN=zeta-test-app", List.of(List.of(2, "other.svc")), false))).isFalse();
    assertThat(
      unprefixed.matches(stubCert("CN=zeta-test-app", List.of(List.of(6, "spiffe://other")), false))
    ).isFalse();
    assertThat(unprefixed.matches(stubCert("CN=x", List.of(List.of(1, "APP@EXAMPLE.COM")), false))).isTrue();
    assertThat(unprefixed.matches(stubCert("CN=x", List.of(List.of(7, "10.0.0.7")), false))).isTrue();
    assertThat(unprefixed.matches(stubCert("CN=x", List.of(List.of(7, "0:0:0:0:0:0:0:1")), false))).isTrue();
    assertThat(unprefixed.matches(stubCert("CN=x", List.of(List.of(7, "2001:0DB8:0:0:0:0:0:000A")), false))).isTrue();
    assertThat(unprefixed.matches(stubCert("CN=x", List.of(List.of(7, "10.0.0.8")), false))).isTrue();
    assertThat(unprefixed.matches(stubCert("CN=x", List.of(List.of(7, "2001:db8::b")), false))).isFalse();
    assertThat(unprefixed.matches(stubCert("CN=x", List.of(List.of(6, "spiffe://mesh/orders")), false))).isTrue();
    assertThat(unprefixed.matches(stubCert("CN=x", List.of(List.of(2, "pod.legacy.svc")), false))).isTrue();
    assertThat(unprefixed.matches(stubCert("CN=*.legacy.svc", List.of(), false))).isFalse();
  }

  @Test
  void parseIpLiteralRejectsMalformedAddresses() {
    assertThat(ClientIdentityMatcher.parseIpLiteral("10.0.0.1")).hasSize(4);
    assertThat(ClientIdentityMatcher.parseIpLiteral("::1")).hasSize(16);
    assertThat(ClientIdentityMatcher.parseIpLiteral("::ffff:10.0.0.1")).hasSize(4);
    assertThat(ClientIdentityMatcher.parseIpLiteral("256.0.0.1")).isNull();
    assertThat(ClientIdentityMatcher.parseIpLiteral("01.0.0.1")).isNull();
    assertThat(ClientIdentityMatcher.parseIpLiteral("1::2::3")).isNull();
    assertThat(ClientIdentityMatcher.parseIpLiteral("1:2:3:4:5:6:7:8:9")).isNull();
    assertThat(ClientIdentityMatcher.parseIpLiteral("orders.svc")).isNull();
  }

  private static X509Certificate stubCert(String rfc2253Subject, List<List<?>> sans, boolean failSan) {
    X500Principal principal = new X500Principal(rfc2253Subject);
    return new X509Certificate() {
      @Override
      public @Nullable List<List<?>> getSubjectAlternativeNames() throws CertificateParsingException {
        if (failSan) {
          throw new CertificateParsingException("malformed SAN");
        }
        return sans;
      }

      @Override
      public X500Principal getSubjectX500Principal() {
        return principal;
      }

      @Override
      public void checkValidity() throws CertificateExpiredException, CertificateNotYetValidException {}

      @Override
      public void checkValidity(Date date) throws CertificateExpiredException, CertificateNotYetValidException {}

      @Override
      public int getVersion() {
        return 3;
      }

      @Override
      public BigInteger getSerialNumber() {
        return BigInteger.ONE;
      }

      @Override
      public Principal getIssuerDN() {
        return principal;
      }

      @Override
      public Principal getSubjectDN() {
        return principal;
      }

      @Override
      public Date getNotBefore() {
        return new Date(0L);
      }

      @Override
      public Date getNotAfter() {
        return new Date(Long.MAX_VALUE);
      }

      @Override
      public byte[] getTBSCertificate() throws CertificateEncodingException {
        return new byte[0];
      }

      @Override
      public byte[] getSignature() {
        return new byte[0];
      }

      @Override
      public String getSigAlgName() {
        return "SHA256withRSA";
      }

      @Override
      public String getSigAlgOID() {
        return "1.2.840.113549.1.1.11";
      }

      @Override
      public byte[] getSigAlgParams() {
        return new byte[0];
      }

      @Override
      public boolean[] getIssuerUniqueID() {
        return null;
      }

      @Override
      public boolean[] getSubjectUniqueID() {
        return null;
      }

      @Override
      public boolean[] getKeyUsage() {
        return null;
      }

      @Override
      public int getBasicConstraints() {
        return -1;
      }

      @Override
      public byte[] getEncoded() throws CertificateEncodingException {
        return new byte[0];
      }

      @Override
      public void verify(PublicKey key) {}

      @Override
      public void verify(PublicKey key, String sigProvider) {}

      @Override
      public String toString() {
        return rfc2253Subject;
      }

      @Override
      public PublicKey getPublicKey() {
        return null;
      }

      @Override
      public Set<String> getCriticalExtensionOIDs() {
        return Set.of();
      }

      @Override
      public byte[] getExtensionValue(String oid) {
        return null;
      }

      @Override
      public Set<String> getNonCriticalExtensionOIDs() {
        return Set.of();
      }

      @Override
      public boolean hasUnsupportedCriticalExtension() {
        return false;
      }
    };
  }
}
