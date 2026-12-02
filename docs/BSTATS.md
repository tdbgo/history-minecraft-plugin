# History 사용 통계

History는 공식 bStats Bukkit 클라이언트의 기본 차트를 사용합니다. 등록된 배포판에서는 History를 사용하고 보고에 참여한 서버 수, 해당 서버들의 동시 접속자 수, History 및 서버 버전 분포를 프로젝트 페이지에서 확인할 수 있습니다. 동시 접속자 수는 보고 시점에 서버에 접속해 있던 인원입니다. 개별 서버 이름, 플레이어 명단, History 명령 횟수는 이 통계에 포함되지 않습니다.

## 공식 대시보드

bStats 계정 `tdb`의 공식 Bukkit 프로젝트는 `playcity-history`이며 전용 ID는 `35853`입니다. History 0.4.0-alpha.12부터 이 ID로 보고합니다. 참여 서버의 데이터가 도착하면 대시보드는 매시 정각과 30분에 집계를 갱신합니다. [공식 대시보드](https://bstats.org/plugin/bukkit/playcity-history/35853)

## 서버 운영자 설정

등록된 배포판은 서버 공통 파일 `plugins/bStats/config.yml`의 `enabled` 값을 따릅니다. 통계를 끄려면 기존 파일에서 `enabled: false`로 설정하고 서버를 정상 재시작합니다. 이 설정은 같은 파일을 사용하는 다른 플러그인에도 적용됩니다. [bStats 서버 운영자 안내](https://bstats.org/docs/server-owners)
