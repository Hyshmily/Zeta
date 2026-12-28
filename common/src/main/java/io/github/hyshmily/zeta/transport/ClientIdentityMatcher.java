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

import io.github.hyshmily.zeta.util.Internal;
import java.security.cert.CertificateParsingException;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import javax.naming.NamingException;
import javax.naming.directory.Attribute;
import javax.naming.ldap.LdapName;
import javax.naming.ldap.Rdn;
import javax.security.auth.x500.X500Principal;
import org.jspecify.annotations.Nullable;

/**
 * Immutable client-certificate SAN/CN identity matcher for one tenant.
 *
 * <p>Owns the single pattern grammar shared by property validation and handshake authorization:
 * optional case-insensitive {@code dns:}, {@code uri:}, and {@code cn:} qualifiers, leading
 * single-label {@code *.} wildcards on DNS entries, canonical IPv4/IPv6 literal comparison without
 * DNS lookups, and RFC 6125 Subject CN fallback for unprefixed entries only when a certificate
 * carries neither DNS nor URI SANs.
 */
@Internal
public final class ClientIdentityMatcher {

  private static final int SAN_EMAIL = 1;
  private static final int SAN_DNS = 2;
  private static final int SAN_URI = 6;
  private static final int SAN_IP = 7;

  /** Empty matcher accepting any mTLS-verified peer certificate. */
  public static final ClientIdentityMatcher ALLOW_ALL = new ClientIdentityMatcher(List.of(), false, false);

  private final boolean hasAnyExactRule;
  private final boolean hasCnRule;
  private final List<Rule> rules;

  private ClientIdentityMatcher(List<Rule> rules, boolean hasCnRule, boolean hasAnyExactRule) {
    this.rules = rules;
    this.hasCnRule = hasCnRule;
    this.hasAnyExactRule = hasAnyExactRule;
  }

  /** Returns whether {@code identity} is a valid SAN/CN allowlist expression. */
  public static boolean isValidPattern(@Nullable String identity) {
    return parseRule(identity) != null;
  }

  /**
   * Compiles validated allowlist patterns into an immutable matcher.
   *
   * @param normalizedIdentities validated allowlist patterns
   * @return compiled matcher, or {@link #ALLOW_ALL} when empty
   * @throws IllegalStateException when any entry fails pattern parsing
   */
  public static ClientIdentityMatcher compile(List<String> normalizedIdentities) {
    if (normalizedIdentities.isEmpty()) {
      return ALLOW_ALL;
    }
    List<Rule> compiled = new ArrayList<>(normalizedIdentities.size());
    boolean hasAnyExact = false;
    boolean hasCn = false;
    for (String entry : normalizedIdentities) {
      Rule rule = parseRule(entry);
      if (rule == null) {
        throw new IllegalStateException("Invalid client identity pattern: " + entry);
      }
      compiled.add(rule);
      hasCn |= rule.kind == Kind.CN;
      hasAnyExact |= rule.kind == Kind.ANY && rule.wildcardDotSuffix == null;
    }
    return new ClientIdentityMatcher(List.copyOf(compiled), hasCn, hasAnyExact);
  }

  /** Returns whether no identity restrictions are configured. */
  public boolean isEmpty() {
    return rules.isEmpty();
  }

  /** Returns whether {@code certificate} satisfies at least one configured rule, or when empty. */
  public boolean matches(@Nullable X509Certificate certificate) {
    if (rules.isEmpty()) {
      return true;
    }
    if (certificate == null) {
      return false;
    }
    Collection<List<?>> altNames;
    try {
      altNames = certificate.getSubjectAlternativeNames();
    } catch (CertificateParsingException e) {
      return false;
    }
    boolean hasDnsOrUri = false;
    if (altNames != null) {
      for (List<?> entry : altNames) {
        if (entry.size() < 2 || !(entry.get(0) instanceof Integer type)) {
          continue;
        }
        if (type == SAN_DNS || type == SAN_URI) {
          hasDnsOrUri = true;
        }
        if (entry.get(1) instanceof String value && matchesSan(type, value)) {
          return true;
        }
      }
    }
    boolean allowUnprefixedCn = !hasDnsOrUri;
    if (!hasCnRule && !(allowUnprefixedCn && hasAnyExactRule)) {
      return false;
    }
    return matchesSubjectCn(certificate, allowUnprefixedCn);
  }

  private boolean matchesSan(int type, String value) {
    return switch (type) {
      case SAN_DNS -> matchesDns(asciiLower(value));
      case SAN_URI -> matchesUri(value);
      case SAN_EMAIL -> matchesEmail(asciiLower(value));
      case SAN_IP -> matchesIp(value);
      default -> false;
    };
  }

  private boolean matchesDns(String lowerValue) {
    for (Rule rule : rules) {
      if (rule.kind != Kind.DNS && rule.kind != Kind.ANY) {
        continue;
      }
      if (rule.asciiExact != null && rule.asciiExact.equals(lowerValue)) {
        return true;
      }
      if (rule.wildcardDotSuffix != null && matchesSingleLabelWildcard(lowerValue, rule.wildcardDotSuffix)) {
        return true;
      }
    }
    return false;
  }

  private boolean matchesUri(String value) {
    for (Rule rule : rules) {
      if (
        (rule.kind == Kind.URI || (rule.kind == Kind.ANY && rule.wildcardDotSuffix == null)) && rule.exact.equals(value)
      ) {
        return true;
      }
    }
    return false;
  }

  private boolean matchesEmail(String lowerValue) {
    for (Rule rule : rules) {
      if (rule.kind == Kind.ANY && rule.asciiExact != null && rule.asciiExact.equals(lowerValue)) {
        return true;
      }
    }
    return false;
  }

  private boolean matchesIp(String value) {
    byte[] candidateIp = parseIpLiteral(value);
    for (Rule rule : rules) {
      if (rule.kind != Kind.ANY || rule.wildcardDotSuffix != null) {
        continue;
      }
      if (candidateIp != null && rule.ipBytes != null) {
        if (Arrays.equals(rule.ipBytes, candidateIp)) {
          return true;
        }
      } else if (rule.exact.equals(value)) {
        return true;
      }
    }
    return false;
  }

  private boolean matchesSubjectCn(X509Certificate certificate, boolean allowUnprefixedCn) {
    try {
      LdapName name = new LdapName(certificate.getSubjectX500Principal().getName(X500Principal.RFC2253));
      for (Rdn rdn : name.getRdns()) {
        Attribute cnAttr = rdn.toAttributes().get("CN");
        if (cnAttr == null) {
          continue;
        }
        for (int i = 0; i < cnAttr.size(); i++) {
          if (cnAttr.get(i) instanceof String cn && matchesCn(cn, allowUnprefixedCn)) {
            return true;
          }
        }
      }
    } catch (NamingException e) {
      return false;
    }
    return false;
  }

  private boolean matchesCn(String cn, boolean allowUnprefixedCn) {
    for (Rule rule : rules) {
      boolean applicable =
        rule.kind == Kind.CN || (allowUnprefixedCn && rule.kind == Kind.ANY && rule.wildcardDotSuffix == null);
      if (applicable && rule.exact.equals(cn)) {
        return true;
      }
    }
    return false;
  }

  private static @Nullable Rule parseRule(@Nullable String identity) {
    if (identity == null) {
      return null;
    }
    String trimmed = identity.trim();
    if (trimmed.isEmpty()) {
      return null;
    }

    Kind kind;
    String payload;
    if (trimmed.regionMatches(true, 0, "dns:", 0, 4)) {
      kind = Kind.DNS;
      payload = trimmed.substring(4).trim();
    } else if (trimmed.regionMatches(true, 0, "uri:", 0, 4)) {
      kind = Kind.URI;
      payload = trimmed.substring(4).trim();
    } else if (trimmed.regionMatches(true, 0, "cn:", 0, 3)) {
      kind = Kind.CN;
      payload = trimmed.substring(3).trim();
    } else {
      kind = Kind.ANY;
      payload = trimmed;
    }
    if (payload.isEmpty()) {
      return null;
    }

    boolean wildcardAllowed = kind == Kind.DNS || kind == Kind.ANY;
    boolean hasWildcard = payload.indexOf('*') >= 0;
    if (hasWildcard) {
      if (!wildcardAllowed || !payload.startsWith("*.")) {
        return null;
      }
      String suffix = payload.substring(2);
      if (suffix.isEmpty() || suffix.indexOf('*') >= 0 || suffix.startsWith(".") || suffix.endsWith(".")) {
        return null;
      }
      return new Rule(kind, payload, null, "." + asciiLower(suffix), null);
    }

    String asciiExact = wildcardAllowed ? asciiLower(payload) : null;
    byte[] ipBytes = kind == Kind.ANY ? parseIpLiteral(payload) : null;
    return new Rule(kind, payload, asciiExact, null, ipBytes);
  }

  private static boolean matchesSingleLabelWildcard(String lowerCandidate, String wildcardDotSuffix) {
    if (!lowerCandidate.endsWith(wildcardDotSuffix)) {
      return false;
    }
    int labelEnd = lowerCandidate.length() - wildcardDotSuffix.length();
    return labelEnd > 0 && lowerCandidate.indexOf('.') == labelEnd;
  }

  private static String asciiLower(String value) {
    StringBuilder out = null;
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      if (c >= 'A' && c <= 'Z') {
        if (out == null) {
          out = new StringBuilder(value);
        }
        out.setCharAt(i, (char) (c + 32));
      }
    }
    return out == null ? value : out.toString();
  }

  /**
   * Parses an IPv4 or IPv6 literal into canonical bytes (4 for IPv4 or IPv4-mapped IPv6, 16 for
   * IPv6) without DNS resolution, or returns {@code null} when {@code text} is not a numeric IP.
   */
  static byte @Nullable [] parseIpLiteral(String text) {
    if (text.isEmpty()) {
      return null;
    }
    if (text.indexOf(':') >= 0) {
      return parseIpv6(text);
    }
    return text.indexOf('.') >= 0 ? parseIpv4(text, 0, text.length()) : null;
  }

  private static byte @Nullable [] parseIpv4(String text, int start, int end) {
    byte[] out = new byte[4];
    int octet = 0;
    int value = 0;
    int digits = 0;
    for (int i = start; i < end; i++) {
      char c = text.charAt(i);
      if (c == '.') {
        if (digits == 0 || octet == 3) {
          return null;
        }
        out[octet++] = (byte) value;
        value = 0;
        digits = 0;
      } else if (c >= '0' && c <= '9') {
        if (digits > 0 && value == 0) {
          return null;
        }
        value = value * 10 + (c - '0');
        if (value > 255) {
          return null;
        }
        digits++;
      } else {
        return null;
      }
    }
    if (digits == 0 || octet != 3) {
      return null;
    }
    out[3] = (byte) value;
    return out;
  }

  private static byte @Nullable [] parseIpv6(String text) {
    int len = text.length();
    int compressAt = text.indexOf("::");
    if (compressAt >= 0 && text.indexOf("::", compressAt + 2) >= 0) {
      return null;
    }

    int pos = 0;
    int headCount = 0;
    int tailCount = 0;
    boolean inTail = false;
    byte[] ipv4Tail = null;
    int[] head = new int[8];
    int[] tail = new int[8];

    if (compressAt == 0) {
      inTail = true;
      pos = 2;
    }

    while (pos < len) {
      int colon = text.indexOf(':', pos);
      int segEnd = colon < 0 ? len : colon;
      if (segEnd == pos) {
        return null;
      }
      if (text.indexOf('.', pos) >= 0 && text.indexOf('.', pos) < segEnd) {
        if (colon >= 0) {
          return null;
        }
        ipv4Tail = parseIpv4(text, pos, len);
        if (ipv4Tail == null) {
          return null;
        }
        pos = len;
        break;
      }

      int group = parseHexGroup(text, pos, segEnd);
      if (group < 0) {
        return null;
      }
      if (!inTail) {
        if (headCount == 8) {
          return null;
        }
        head[headCount++] = group;
      } else {
        if (tailCount == 8) {
          return null;
        }
        tail[tailCount++] = group;
      }

      if (colon < 0) {
        break;
      }
      if (colon + 1 < len && text.charAt(colon + 1) == ':') {
        if (inTail) {
          return null;
        }
        inTail = true;
        pos = colon + 2;
      } else {
        pos = colon + 1;
        if (pos == len) {
          return null;
        }
      }
    }

    int ipv4Groups = ipv4Tail != null ? 2 : 0;
    int totalGroups = headCount + tailCount + ipv4Groups;
    if (compressAt >= 0 ? totalGroups >= 8 : totalGroups != 8) {
      return null;
    }

    byte[] out = new byte[16];
    int outIdx = 0;
    for (int i = 0; i < headCount; i++) {
      out[outIdx++] = (byte) (head[i] >>> 8);
      out[outIdx++] = (byte) head[i];
    }
    int zeros = 8 - totalGroups;
    outIdx += zeros * 2;
    for (int i = 0; i < tailCount; i++) {
      out[outIdx++] = (byte) (tail[i] >>> 8);
      out[outIdx++] = (byte) tail[i];
    }
    if (ipv4Tail != null) {
      System.arraycopy(ipv4Tail, 0, out, outIdx, 4);
    }

    // Match JDK InetAddress.getByAddress: collapse IPv4-mapped ::ffff:a.b.c.d to 4-byte IPv4.
    if (isIpv4Mapped(out)) {
      return Arrays.copyOfRange(out, 12, 16);
    }
    return out;
  }

  private static int parseHexGroup(String text, int start, int end) {
    int count = end - start;
    if (count <= 0 || count > 4) {
      return -1;
    }
    int value = 0;
    for (int i = start; i < end; i++) {
      int digit = Character.digit(text.charAt(i), 16);
      if (digit < 0) {
        return -1;
      }
      value = (value << 4) | digit;
    }
    return value;
  }

  private static boolean isIpv4Mapped(byte[] addr) {
    for (int i = 0; i < 10; i++) {
      if (addr[i] != 0) {
        return false;
      }
    }
    return addr[10] == (byte) 0xFF && addr[11] == (byte) 0xFF;
  }

  private enum Kind {
    ANY,
    DNS,
    URI,
    CN,
  }

  private record Rule(
    Kind kind,
    String exact,
    @Nullable String asciiExact,
    @Nullable String wildcardDotSuffix,
    byte @Nullable [] ipBytes
  ) {}
}
