# apache/hadoop:3.3.6 with Python 3, for the Hadoop Streaming job (mapreduce/mapper.py, reducer.py).
# The official image is CentOS 7 with only Python 2; CentOS 7 is end of life, so its packages come
# from vault.centos.org. Gives Python 3.6, which the mapper and reducer support.
#
#   docker build -t aero-hadoop:3.3.6 - < k8s/hadoop-python.Dockerfile   (k8s/mapreduce.sh does this)
FROM apache/hadoop:3.3.6
USER root
RUN sed -i -e 's/^mirrorlist/#mirrorlist/' \
           -e 's|^#\?baseurl=http://mirror.centos.org|baseurl=http://vault.centos.org|' /etc/yum.repos.d/CentOS-*.repo \
 && yum -y --disablerepo='epel*' install python3 \
 && yum clean all && rm -rf /var/cache/yum
USER hadoop
