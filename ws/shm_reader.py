import struct  # struct 모듈은 바이너리 데이터를 Python 타입으로 변환할 때 사용
import time  # 시간 측정 및 sleep 기능 사용
from multiprocessing import shared_memory  # multiprocessing 모듈의 공유 메모리 기능

SHM_NAME = "isac_demo_shm"  # writer와 합의한 공유 메모리 이름
# "="는 네이티브 정렬 없이 리틀엔디안 고정, "Q"는 8바이트 부호 없는 정수
HEADER_STRUCT = struct.Struct("=QQ")  # 헤더는 64비트 정수 2개(버전, payload 길이)
HEADER_SIZE = HEADER_STRUCT.size  # 헤더의 바이트 크기
DIM_FRAMES = 40  # 1차원(프레임) 크기
DIM_Y = 1001  # 2차원 크기
DIM_X = 1001  # 3차원 크기
FLOAT_STRUCT = struct.Struct("=d")  # double(8바이트) 하나를 해석하기 위한 struct
ELEMENT_COUNT = DIM_FRAMES * DIM_Y * DIM_X  # 전체 double 원소 수
PAYLOAD_SIZE = ELEMENT_COUNT * FLOAT_STRUCT.size  # 전체 payload 바이트 수
POLL_INTERVAL = 0.05  # 버전 변화를 폴링할 때 잠깐 멈추는 시간(초)
STALE_TIMEOUT = 5.0  # 일정 시간 동안 변화 없으면 재연결
SAMPLE_POINTS = [  # 출력으로 확인할 샘플 좌표 목록
    (0, 0, 0),
    (0, 1000, 1),
    (39, 1000, 1000),
]


def attach_shared_memory():
    """공유 메모리에 연결할 때까지 반복 시도한다."""
    while True:  # 연결 성공할 때까지 루프
        try:
            shm = shared_memory.SharedMemory(name=SHM_NAME)  # 이름으로 공유 메모리 attach
            print(  # 연결 정보를 사용자에게 보여줌
                f"공유 메모리 `{SHM_NAME}`에 연결했습니다. "
                f"shape={DIM_FRAMES}x{DIM_Y}x{DIM_X}, "
                f"payload={PAYLOAD_SIZE / (1024 * 1024):.2f} MB"
            )
            return shm  # 연결 성공 시 SharedMemory 객체 반환
        except FileNotFoundError:
            print("공유 메모리가 아직 준비되지 않았습니다. 0.5초 후 재시도합니다.")  # 아직 writer가 안 띄워졌을 때
            time.sleep(0.5)  # 잠시 대기한 뒤 재시도


def flatten_index(frame, row, col):
    """3차원 좌표를 1차원 인덱스로 변환한다."""
    return (frame * DIM_Y * DIM_X) + (row * DIM_X) + col  # row-major 순서로 flatten


def read_samples(payload):
    """payload에서 몇 개의 샘플 값을 추출해 리스트로 반환한다."""
    samples = []  # 결과를 모을 리스트
    for frame, row, col in SAMPLE_POINTS:  # 지정된 좌표 각각에 대해
        idx = flatten_index(frame, row, col)  # 1차원 인덱스 계산
        offset = idx * FLOAT_STRUCT.size  # 바이트 오프셋 계산
        value = FLOAT_STRUCT.unpack_from(payload, offset)[0]  # 해당 위치 double 추출
        samples.append(((frame, row, col), value))  # (좌표, 값) 형태로 저장
    return samples  # 샘플 목록 반환


def read_if_changed(shm, last_version, timeout):
    """버전이 변해 안정된 데이터가 있을 때까지 기다린 후 데이터를 반환한다."""
    buffer = shm.buf  # SharedMemory에서 raw buffer 획득
    deadline = time.time() + timeout  # timeout을 계산하기 위한 기준 시각
    while True:  # 안정된 스냅샷이 나올 때까지 반복
        version_before, payload_size = HEADER_STRUCT.unpack_from(buffer, 0)  # 헤더 읽기
        if version_before & 1 or version_before == last_version:  # writer가 기록 중이거나 새 데이터가 없으면
            if time.time() >= deadline:
                raise TimeoutError  # timeout 되었으면 예외 발생
            time.sleep(POLL_INTERVAL)  # 잠깐 쉰 후 다시 체크
            continue  # 루프 처음으로

        payload_size = min(  # 실제 payload 길이가 이상하게 크더라도 안전한 길이만 사용
            payload_size,
            PAYLOAD_SIZE,
            len(buffer) - HEADER_SIZE,
        )
        payload = bytes(buffer[HEADER_SIZE : HEADER_SIZE + payload_size])  # payload를 byte로 복사

        version_after = HEADER_STRUCT.unpack_from(buffer, 0)[0]  # 복사 직후 버전을 다시 확인
        if version_before != version_after or (version_after & 1):  # 중간에 writer가 또 썼다면
            continue  # 방금 읽은 payload는 버리고 다시 시도

        return version_after, payload  # 안정된 버전과 payload 반환


def main():
    shm = attach_shared_memory()  # 공유 메모리에 연결
    last_version = 0  # 마지막으로 본 버전 초기화
    try:
        while True:  # 무한 루프로 계속 감시
            try:
                version, payload = read_if_changed(shm, last_version, STALE_TIMEOUT)  # 새 데이터 기다림
            except TimeoutError:
                print("버전 변화가 없습니다. 공유 메모리에 다시 연결합니다.")  # timeout 안내
                shm.close()  # 기존 공유 메모리 닫기
                shm = attach_shared_memory()  # 새로 연결
                last_version = 0  # 버전 초기화
                continue  # 다음 iteration

            if version == last_version:  # 혹시 버전이 동일하면 스킵
                continue

            samples = read_samples(payload)  # 샘플 값 추출
            sample_msg = ", ".join(  # 샘플을 사람이 읽기 좋게 문자열로 구성
                f"[{f:02d}][{r:04d}][{c:04d}]={val:.10f}"
                for (f, r, c), val in samples
            )
            print(  # 버전, payload 크기, 샘플 값 출력
                f"버전 {version // 2} 수신 - "
                f"{len(payload):,}바이트 ({len(payload) / (1024 * 1024):.2f} MB)\n"
                f"  샘플: {sample_msg}"
            )
            last_version = version  # 이번 버전을 마지막 버전으로 기록
    except KeyboardInterrupt:
        print("\n리더를 종료합니다.")  # Ctrl+C 처리
    finally:
        shm.close()  # 종료 시 공유 메모리 닫기


if __name__ == "__main__":
    main()  # 스크립트 단독 실행 시 main 함수 호출
