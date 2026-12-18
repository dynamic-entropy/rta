# XRootD 5.9.9 from the XRootD stable EL9 repository.
# The stable repo also publishes 6.x under the same package names, so
# every package is pinned to 5.9.9-1.el9. A floating install would
# pull 6.x.

FROM almalinux:9@sha256:02df05719ef287ebd0df0a1eedb9172a00bd70703aed7b25660e426b8e0d6047

RUN curl -fsSL -o /etc/yum.repos.d/xrootd.repo https://xrootd.web.cern.ch/xrootd.repo \
    && dnf install -y epel-release \
    && /usr/bin/crb enable \
    && dnf install -y --allowerasing \
        xrootd-5.9.9-1.el9 \
        xrootd-libs-5.9.9-1.el9 \
        xrootd-client-5.9.9-1.el9 \
        xrootd-client-libs-5.9.9-1.el9 \
        xrootd-server-5.9.9-1.el9 \
        xrootd-server-libs-5.9.9-1.el9 \
        xrootd-scitokens-5.9.9-1.el9 \
        xrootd-selinux-5.9.9-1.el9 \
        openssl \
        ca-certificates \
        iproute \
    && dnf clean all \
    && rpm -q xrootd xrootd-server xrootd-libs xrootd-server-libs xrootd-scitokens \
    && rpm -q xrootd | grep -q '5.9.9-1' \
    && rpm -ql xrootd-server-libs | grep -q 'libXrdHttp' \
    && rpm -ql xrootd-server-libs | grep -q 'libXrdHttpTPC' \
    && rpm -ql xrootd-scitokens | grep -q 'libXrdAccSciTokens' \
    && (getent group xrootd || groupadd --system xrootd) \
    && (id xrootd || useradd --system --gid xrootd --home-dir /var/spool/xrootd --shell /sbin/nologin xrootd) \
    && id xrootd

COPY xrootd-standalone.cfg xrootd-server.cfg xrootd-manager.cfg scitokens.cfg /etc/xrootd/
COPY entrypoint.sh /usr/local/bin/xrootd-entrypoint
RUN chmod 755 /usr/local/bin/xrootd-entrypoint

# The RPM directories are often root-owned. The entrypoint recreates
# them owned by xrootd before the daemon starts.
ENTRYPOINT ["/usr/local/bin/xrootd-entrypoint"]
