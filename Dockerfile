# Runs the test suite on Linux, where the io_uring storage environment joins the default one.
# io_uring needs two docker run flags:
#   --security-opt seccomp=unconfined   (Docker's default seccomp profile blocks io_uring)
#   --ulimit memlock=-1                 (each ring counts against RLIMIT_MEMLOCK)
#
#   docker build -t solarium-test .
#   docker run --rm --security-opt seccomp=unconfined --ulimit memlock=-1 solarium-test
#
# The tests run on net10.0. To run them on net11.0, build the image with
#   docker build --build-arg SolariumTestFramework=net11.0 -t solarium-test-net11 .

FROM mcr.microsoft.com/dotnet/sdk:11.0
# global.json takes the .NET 11 SDK. The net10.0 tests need the .NET 10 runtimes too: Microsoft.NETCore.App, and
# Microsoft.AspNetCore.App for the Kommander and Kahuna tests.
COPY --from=mcr.microsoft.com/dotnet/aspnet:10.0 /usr/share/dotnet/shared /usr/share/dotnet/shared
# MSBuild reads an environment variable as a property, so this one sets the test framework (Directory.Build.props)
# for the restore, the build and the test run alike.
ARG SolariumTestFramework=net10.0
ENV SolariumTestFramework=$SolariumTestFramework
WORKDIR /src
COPY global.json Directory.Build.props Solarium.slnx ./
COPY src/ src/
COPY tests/ tests/
COPY benchmarks/ benchmarks/
RUN dotnet restore
RUN dotnet build -c Release --no-restore
ENTRYPOINT ["dotnet", "test", "-c", "Release", "--no-build", "--logger", "console;verbosity=normal"]
