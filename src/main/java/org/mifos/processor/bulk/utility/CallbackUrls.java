package org.mifos.processor.bulk.utility;

import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Checks a caller's {@code X-CallbackURL} before bulk-processor sends anything to it.
 *
 * <p>
 * The URL used to go straight into a Camel {@code toD(...)} endpoint, so it could name any Camel component, such as
 * {@code direct:<route>} or {@code smtp:}, as well as any internal host (PHEE-515). Only an absolute {@code http} or
 * {@code https} URL with a host is accepted now, and, if {@code callback.allowed-hosts} lists any, only to those hosts.
 * </p>
 */
public final class CallbackUrls {

    private CallbackUrls() {}

    /**
     * The URL, checked.
     *
     * @param allowedHosts
     *            hosts callbacks may go to, lower case; empty allows any host
     * @throws IllegalArgumentException
     *             saying why, if it isn't an acceptable callback URL
     */
    public static URI check(String url, Set<String> allowedHosts) {
        if (url == null || url.isBlank()) {
            throw new IllegalArgumentException("no callback URL");
        }
        URI uri;
        try {
            uri = new URI(url.trim());
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("the callback URL isn't a valid URL", e);
        }
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        if (!scheme.equals("http") && !scheme.equals("https")) {
            throw new IllegalArgumentException("the callback URL must be http or https");
        }
        if (uri.getHost() == null || uri.getHost().isBlank()) {
            throw new IllegalArgumentException("the callback URL has no host");
        }
        if (uri.getUserInfo() != null) {
            throw new IllegalArgumentException("the callback URL must not carry credentials");
        }
        if (!allowedHosts.isEmpty() && !allowedHosts.contains(uri.getHost().toLowerCase(Locale.ROOT))) {
            throw new IllegalArgumentException("the callback URL's host isn't in callback.allowed-hosts");
        }
        return uri;
    }

    /** Looks a host name up; {@code InetAddress::getAllByName} outside tests. */
    @FunctionalInterface
    public interface Resolver {

        InetAddress[] resolve(String host) throws UnknownHostException;
    }

    /**
     * Refuses a callback host that is, or resolves to, a loopback, link-local (including the cloud metadata address
     * 169.254.169.254), unspecified or multicast address. Private (site-local) addresses stay allowed: in-cluster
     * callbacks are the normal case. Restrict the hosts further with {@code callback.allowed-hosts}.
     *
     * <p>
     * The name is resolved here, when it's checked; a host whose DNS answer changes before the call isn't caught.
     * </p>
     *
     * @throws IllegalArgumentException
     *             saying why, if the host doesn't resolve or resolves to such an address
     */
    public static void checkAddress(URI uri, Resolver resolver) {
        InetAddress[] addresses;
        try {
            addresses = resolver.resolve(uri.getHost());
        } catch (UnknownHostException e) {
            throw new IllegalArgumentException("the callback URL's host doesn't resolve", e);
        }
        for (InetAddress address : addresses) {
            if (address.isLoopbackAddress() || address.isLinkLocalAddress() || address.isAnyLocalAddress()
                    || address.isMulticastAddress()) {
                throw new IllegalArgumentException("the callback URL's host is a loopback, link-local or other local address");
            }
        }
    }

    /** {@code callback.allowed-hosts}, a comma-separated list, as a set of lower-case host names. */
    public static Set<String> parseAllowedHosts(String commaSeparated) {
        if (commaSeparated == null || commaSeparated.isBlank()) {
            return Set.of();
        }
        return Arrays.stream(commaSeparated.toLowerCase(Locale.ROOT).split(",")).map(String::trim).filter(host -> !host.isEmpty())
                .collect(Collectors.toUnmodifiableSet());
    }
}
