include('Tiltfile.infra')
load('ext://restart_process', 'docker_build_with_restart')

aegis_env_app = os.getenv('AEGIS_ENV', 'local')

# include() doesn't share Tiltfile.infra's globals, so read ports.json again
port_map_data = decode_json(str(read_file('scripts/ports.json')))
raw_app_ports = port_map_data.get(aegis_env_app, port_map_data['local'])
aegis_ports = {
    'cp': ['{0}:{0}'.format(raw_app_ports['cp'])] if raw_app_ports.get('cp') else [],
    'agent': ['{0}:{0}'.format(raw_app_ports['agent'])] if raw_app_ports.get('agent') else [],
    'sink': ['{0}:{0}'.format(raw_app_ports['sink'])] if raw_app_ports.get('sink') else []
}

# Push images to the local registry instead of using `kind load`.
# This bypasses the kind load / containerd config version incompatibility.
default_registry('localhost:5001')

docker_build(
    'aegis-control-plane',
    '.',
    dockerfile='services/control-plane/Dockerfile',
    only=['services/control-plane', 'services/pkg', 'gen', 'go.mod', 'go.sum'],
)

# kafka-go consumers that join before their topic exists never get its partitions
k8s_resource(
    workload='aegis-control-plane',
    port_forwards=aegis_ports['cp'],
    resource_deps=['init-kafka'],
    labels=['control-plane']
)

# compiled binary, no live update. first build is slow (vcpkg builds grpc)
docker_build(
    'aegis-agent',
    '.',
    dockerfile='services/agent/Dockerfile',
    target='runtime',
    only=['services/agent', 'proto', 'contracts', 'tests/integration/agent/requirements.txt'],
    ignore=['services/agent/out'],
)

k8s_resource(
    workload='aegis-agent',
    port_forwards=aegis_ports['agent'],
    labels=['agent']
)

docker_build_with_restart(
    'aegis-composer',
    '.',
    dockerfile='services/composer/Dockerfile',
    only=['services/composer', 'services/pkg', 'contracts/redaction', 'pyproject.toml', 'requirements.lock'],
    entrypoint=['python', '-m', 'services.composer'],
    live_update=[
        # a lock change needs a rebuild (the image runs as non-root)
        fall_back_on(['pyproject.toml', 'requirements.lock']),
        sync('services/composer', '/workspace/services/composer'),
        sync('services/pkg', '/workspace/services/pkg'),
    ],
)

k8s_resource(
    workload='aegis-composer',
    resource_deps=['init-kafka'],
    labels=['composer']
)

docker_build(
    'aegis-sink',
    '.',
    dockerfile='services/sink/Dockerfile',
    only=['services/sink', 'services/pkg', 'gen', 'go.mod', 'go.sum'],
)

k8s_resource(
    workload='aegis-sink',
    port_forwards=aegis_ports['sink'],
    resource_deps=['init-kafka'],
    labels=['sink']
)
