FROM pgconsul:base

# The package is pre-installed in the base image, here it is re-pinned to the
# commit the current test run was started with.
ARG FAULTSTORM_REPO=git+https://github.com/munakoiso/faultstorm.git
ARG FAULTSTORM_COMMIT=main

COPY docker/faultstorm/*.py /root/

RUN pip3 install --timeout 120 --retries 3 "faultstorm[postgres] @ ${FAULTSTORM_REPO}@${FAULTSTORM_COMMIT}"
