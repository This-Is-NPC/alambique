# Changelog

## [0.20.0](https://github.com/This-Is-NPC/alambique/compare/v0.19.0...v0.20.0) (2026-12-04)


### Features

* **clone:** add logical cell cloning API ([8b4a335](https://github.com/This-Is-NPC/alambique/commit/8b4a3351f29b298a08d204db3cb24a1d0bf2203f))
* **config:** add presets and resource budgets ([55f97d6](https://github.com/This-Is-NPC/alambique/commit/55f97d680ac2ea1edd95e4a01de2dbddab4fa5ed))
* **crypto:** add per-cell envelope encryption ([9404946](https://github.com/This-Is-NPC/alambique/commit/94049465ed41aca080d2171bdde564a4c92d1ac9))
* **ecto:** add optional cell-scoped Ecto API ([9c05dc6](https://github.com/This-Is-NPC/alambique/commit/9c05dc689a1548a128c2ca38bd9309e771c99e51))
* **move:** add two-phase pre-warm handoff ([d404d83](https://github.com/This-Is-NPC/alambique/commit/d404d838858c47b655adab06e761feb4e83928ec))
* **replication:** add N/N-1 format negotiation ([f38571d](https://github.com/This-Is-NPC/alambique/commit/f38571dae5b389550b0a3bd79e0a10f573e5dd24))


### Bug Fixes

* **clone:** simplify feed cleanup and fix test ctx ([e2d49cc](https://github.com/This-Is-NPC/alambique/commit/e2d49ccdfcfcc6260c4581cc2f5e133580176324))
* **crypto:** pin binary sizes and match sidecar returns ([e32fb93](https://github.com/This-Is-NPC/alambique/commit/e32fb93f00b773cf7e1d17041028e20ec3823cfc))
* **ecto:** resolve Ecto 3.15 query AST types and lock deps ([aa69c96](https://github.com/This-Is-NPC/alambique/commit/aa69c96deacbecdc9d93fcb7f2aa788e7c42f05d))
* **facts:** write memory before publishing cache ([c44dd57](https://github.com/This-Is-NPC/alambique/commit/c44dd578e45a46b7e947ef2ee3f298179709705a))
* **move:** pre-hibernate catch-up and cutover retry ([3c5d4df](https://github.com/This-Is-NPC/alambique/commit/3c5d4dfbad0339322d7da16e11c09e5f57b8aa51))
* **s3:** handle S3/R2 quirks and add compat suite ([6f6ebd7](https://github.com/This-Is-NPC/alambique/commit/6f6ebd7eaa9418382c39d11ae095900289cb0fb8))
* **store:** harden breaker overload handling ([0a4d4b4](https://github.com/This-Is-NPC/alambique/commit/0a4d4b4ea633e5c8c775e9945c131f3ca20e4187))

## [0.19.0](https://github.com/This-Is-NPC/alambique/compare/v0.18.0...v0.19.0) (2026-11-27)


### Features

* **bench:** choose how finely the release case interleaves ([f1b31de](https://github.com/This-Is-NPC/alambique/commit/f1b31deedf0b0d7d2bd52505434a3239645399fe))
* **bench:** pick the idle variants of the capacity case ([448bebb](https://github.com/This-Is-NPC/alambique/commit/448bebbc96889ae31f8da898e6fbd0e24ad712a5))
* **cell:** close the connection of an idle cell ([d6138ff](https://github.com/This-Is-NPC/alambique/commit/d6138ff534103d5bb8f3be11c175aae58bf9acba))
* **cell:** let a cell choose the lazy restore mode ([7059319](https://github.com/This-Is-NPC/alambique/commit/7059319bee691fdb7fc2fd59cab4cd41a95b8c62))
* **cell:** refresh the options of an awake cell ([c0907bb](https://github.com/This-Is-NPC/alambique/commit/c0907bb299f9ac6ca1fe46d58f9f870f10d0ce5c))
* **cell:** refuse a refresh that changes locking_mode ([c15c4c4](https://github.com/This-Is-NPC/alambique/commit/c15c4c4b69cada58b1d9dea8d6d0e57833917831))
* **cell:** resolve per-cell options at wake ([ec8ad9f](https://github.com/This-Is-NPC/alambique/commit/ec8ad9fb84eabc906cd4c04f2ea0731dec0e4262))
* **cell:** set cleanup_after_ms and track_bytes per cell ([d3b10fc](https://github.com/This-Is-NPC/alambique/commit/d3b10fc2d44507ef91f71d6ad128f8aaf22d0bc5))
* **cell:** store lazy_restore mode on a refresh ([34b7a5b](https://github.com/This-Is-NPC/alambique/commit/34b7a5b5e9314c81957c06d2957bb769d576f30e))
* **config:** add awake.idle_close_after_ms ([b6cbed8](https://github.com/This-Is-NPC/alambique/commit/b6cbed8df52cd5d447db18c951cf991a06653035))
* **config:** add cell_options and node limits ([d170d6b](https://github.com/This-Is-NPC/alambique/commit/d170d6b9febeb6c686a923e0f28493538ee256ea))
* **config:** add the page_sidecar setting ([4aab027](https://github.com/This-Is-NPC/alambique/commit/4aab027936d10ff5412fee72e2b0e36577620345))
* **config:** add the whole mode of the lazy restore ([af15db6](https://github.com/This-Is-NPC/alambique/commit/af15db6218d7cddb64ffea668beb98ab8b38201b))
* **config:** default the lookaside to 512 by 16 ([a1defcc](https://github.com/This-Is-NPC/alambique/commit/a1defcc52ed9029359bd5a191f1a173bfb6de820))
* **config:** document and test native hand-over options ([058027d](https://github.com/This-Is-NPC/alambique/commit/058027df3be5b31dbbfc2197fe63677f521f0c4f))
* **config:** refuse the idle close with exclusive locking ([4ddbcb1](https://github.com/This-Is-NPC/alambique/commit/4ddbcb19b75863b3fe55d7747dbf1f772ba9c946))
* **facts:** report a closed connection ([71b79e7](https://github.com/This-Is-NPC/alambique/commit/71b79e730e4bb908651579ae4b39bf5f74841e3a))
* **feed:** add feed.reader_close ([3904909](https://github.com/This-Is-NPC/alambique/commit/390490947ff839860677a8e955213d04e67738c4))
* **feed:** close the sender's reader after each read ([93fa88f](https://github.com/This-Is-NPC/alambique/commit/93fa88f9afc9081e9abb2b07dd714be74edd5bbf))
* **feed:** hand rows over as native binaries ([e4ac4bb](https://github.com/This-Is-NPC/alambique/commit/e4ac4bb87c1eacb4ddf7bb683f867bcdbc7d6679))
* **native:** close a connection and keep its hold ([ab12c56](https://github.com/This-Is-NPC/alambique/commit/ab12c562ec33011a017056557c5f2c9184ee38bc))
* **nif:** add the page arena ([7281f66](https://github.com/This-Is-NPC/alambique/commit/7281f6605abd1f022400846d7f40fb1287442ce6))
* **nif:** add the page-hash sidecar format ([0bfe60b](https://github.com/This-Is-NPC/alambique/commit/0bfe60b07deab70c9a3f7023dcc4d0de478d511d))
* **nif:** allocate page-cache blocks in the arena ([7a0d8dc](https://github.com/This-Is-NPC/alambique/commit/7a0d8dc4f38c4b7cbed4d71dd33b59b5f9d61fd7))
* **nif:** build feed records in sqlite_feed_rows ([2a3c789](https://github.com/This-Is-NPC/alambique/commit/2a3c7891c2934a3a53b462472f0c18f758245669))
* **nif:** limit the regions with a load setting ([4d93feb](https://github.com/This-Is-NPC/alambique/commit/4d93feb0a1816bc33e37718feecac4df35517263))
* **nif:** load the arena settings from config ([dce6dd5](https://github.com/This-Is-NPC/alambique/commit/dce6dd58179917261552b530e81617746b778542))
* **nif:** report the arena in the native stats ([7cd4c09](https://github.com/This-Is-NPC/alambique/commit/7cd4c0925917499e5dccb09b52839925724b123c))
* **nif:** set the trim thread's idle wait with a load setting ([50186e5](https://github.com/This-Is-NPC/alambique/commit/50186e5be372aa30df22649397646d9d89856c4d))
* **nif:** turn the page arena on by default ([1876345](https://github.com/This-Is-NPC/alambique/commit/18763457f6e22bb1426aca2b5569cf78013450e8))
* refresh the options of every awake cell ([ab8163e](https://github.com/This-Is-NPC/alambique/commit/ab8163e22ab78470e7bf57c4c73fe81546b791cb))
* **replication:** trust pages that match a sidecar ([a5bdd8d](https://github.com/This-Is-NPC/alambique/commit/a5bdd8d873a525b2f6b888405e238051ec497db4))
* **replication:** write the page sidecar after each object ([57f5724](https://github.com/This-Is-NPC/alambique/commit/57f57244adb9df2bbf130ed8abff724e6ab42a46))
* **sql:** add locking_mode exclusive for cells ([226f7ad](https://github.com/This-Is-NPC/alambique/commit/226f7adbe4f8ed04a32c5af8cb9ae29bb77b2da9))
* **sqlite:** set a connection's lookaside ([b6c1c71](https://github.com/This-Is-NPC/alambique/commit/b6c1c717ecf81f2006751060e3464e94ae165312))
* **sql:** let a cell set its locking_mode ([415c267](https://github.com/This-Is-NPC/alambique/commit/415c26778cd6e85c1b41ba4d669692945c935d3b))
* **trash:** delete sidecars with their objects ([ed1432f](https://github.com/This-Is-NPC/alambique/commit/ed1432fd75632fdf446894d6eb65f9dd32ab09f3))
* **wake:** let a cell set its own lookaside ([1d24909](https://github.com/This-Is-NPC/alambique/commit/1d24909c3169c7d461448701ec5756a9101bd8b6))
* **wake:** make the database open reusable ([5072bd6](https://github.com/This-Is-NPC/alambique/commit/5072bd68539591f3a283f5e67e2a7140a2d7e813))
* **wake:** pass the lookaside to each cell ([13b6ab2](https://github.com/This-Is-NPC/alambique/commit/13b6ab2b7b9cbfdec92f0c8d30e5f5b457080fbb))
* **wake:** read cache_kib through the cell accessor ([41ad10e](https://github.com/This-Is-NPC/alambique/commit/41ad10e391636eecce654929dcbd563586a3315f))


### Bug Fixes

* **alloc:** one unsafe operation per block, no wrapped casts ([2ac84e4](https://github.com/This-Is-NPC/alambique/commit/2ac84e423ebbb6012b0cc2b384459c012d898d0a))
* **arena:** look the book tables up with get ([630e69b](https://github.com/This-Is-NPC/alambique/commit/630e69be85bd72cf513fc1a4c228d1f850b52e82))
* **bench:** cap the cells of capacity and place their files ([bd1f43a](https://github.com/This-Is-NPC/alambique/commit/bd1f43a2db097219ae72f4d615171767410cb96a))
* **bench:** clean up after each case and retry timeouts ([4dd7ee0](https://github.com/This-Is-NPC/alambique/commit/4dd7ee0b1b6f17e9315d91ee645da7377774607a))
* **bench:** give a closing cell time to answer ([5643041](https://github.com/This-Is-NPC/alambique/commit/564304125454e89aa2f1298564ef9d522b67ac10))
* **bench:** measure the process, shrink in bulk, retry the load ([546c72c](https://github.com/This-Is-NPC/alambique/commit/546c72c5348d8f3375797b078911e61737e72209))
* **bench:** open each case's connections under new names ([fb737c8](https://github.com/This-Is-NPC/alambique/commit/fb737c837abc7459e3a8f8f748164216955f38d6))
* **bench:** remove what each pass wrote and keep going ([854d159](https://github.com/This-Is-NPC/alambique/commit/854d159790dc40c85744bbde229a3ddaa5bea316))
* **capture:** compare wal-index salts as bytes ([edbad61](https://github.com/This-Is-NPC/alambique/commit/edbad61e69abfc7d778e5d1f13a14ea8b96ebd16))
* **capture:** end a WAL scan at the wal-index ([30f3385](https://github.com/This-Is-NPC/alambique/commit/30f338574de3116980fae1792e459c3ef4c4bd80))
* **cell:** end the sidecar write with the cell ([a9f370b](https://github.com/This-Is-NPC/alambique/commit/a9f370b71fcb1adfcbccbe97d77cb0918b485fe4))
* **cell:** keep the state type through the options resolve ([4b65a65](https://github.com/This-Is-NPC/alambique/commit/4b65a6530cff16097740887fb2cd3f86fe19305a))
* **cell:** name the ignored results, split publish ([567ff2b](https://github.com/This-Is-NPC/alambique/commit/567ff2bc6cad10981cd57c0d6921570d40c4fb6e))
* **cell:** read the live db through SQLite's file ([77f9a33](https://github.com/This-Is-NPC/alambique/commit/77f9a3306039cd7a0793df0d117e7b2c0e829e2e))
* **cell:** run the due feed cleanup before the close ([8138878](https://github.com/This-Is-NPC/alambique/commit/813887859ed80967ff255c9686e30c268e622eb2))
* **cell:** type the lease arithmetic as integers ([6107c09](https://github.com/This-Is-NPC/alambique/commit/6107c094c7c515d6cdff6ce95274b0bdd07e7e88))
* **cleanup:** make the ignored results explicit ([eace6a7](https://github.com/This-Is-NPC/alambique/commit/eace6a74fa9afeebd57f918c23cc1a4539cf7c52))
* **compaction:** return :ok from the hold remove ([c78c6ec](https://github.com/This-Is-NPC/alambique/commit/c78c6eccbbb9a314aab7772a8fe4ae038036d24e))
* **config:** accept nil idle timeout limits ([6d68a92](https://github.com/This-Is-NPC/alambique/commit/6d68a92e80b86074c69c12163744bfa58c929f94))
* **config:** derive callback timeouts from the renew floor ([cf55516](https://github.com/This-Is-NPC/alambique/commit/cf55516787ca0538a5a05810d177c220059a9486))
* **config:** return :ok from the compaction counts check ([f515d3f](https://github.com/This-Is-NPC/alambique/commit/f515d3f67b6c98b6eb5053f8a972faf7fd0d83c4))
* **config:** type the node fields, guard slot count ([0eb6d45](https://github.com/This-Is-NPC/alambique/commit/0eb6d45d0b2cb4232306f15d9a88a2da8c23bd2b))
* **crc:** build the table at first use without indexing ([519415b](https://github.com/This-Is-NPC/alambique/commit/519415b518b77983fa27c6a94cf7f908a88664f2))
* **crc:** build the test data without a cast ([27fe497](https://github.com/This-Is-NPC/alambique/commit/27fe497886cec91e3df0164c9aa564401ef34da6))
* **fault:** split the points that can fail ([cb39ec0](https://github.com/This-Is-NPC/alambique/commit/cb39ec0d6913c4499b3c53bd906fbb00b78dcfbc))
* **feed:** log a refused table name once ([6f0d353](https://github.com/This-Is-NPC/alambique/commit/6f0d353e2245a56bce3bee73e235e27950c7354c))
* **held:** read the wal-index header one operation at a time ([72d6b09](https://github.com/This-Is-NPC/alambique/commit/72d6b09caec8c31a5cf5d01049298acb77aab255))
* **inflight:** log a marker that cannot be written ([b1950b0](https://github.com/This-Is-NPC/alambique/commit/b1950b0a9b47f1ae7ccc3460631e97da5d668d57))
* **instance:** build optional children only when on ([bb7f5bf](https://github.com/This-Is-NPC/alambique/commit/bb7f5bffc98968c86286a727f8262e77712bb72c))
* **lazy:** reach per-page state through checked accessors ([a04e00f](https://github.com/This-Is-NPC/alambique/commit/a04e00f4a3c3683f0cd0453f0b531a9a65bbfaa9))
* **load:** sequence sleeps instead of and-ing them ([ef1638b](https://github.com/This-Is-NPC/alambique/commit/ef1638b7dbf4d3caf39f0be2b580834249c86ed9))
* **native:** give every NIF stub a spec ([2989517](https://github.com/This-Is-NPC/alambique/commit/298951726047211ca6837de137b45b49ad6fcce8))
* **nif:** build the fuzz targets with Sums::to_vec ([d8a69e6](https://github.com/This-Is-NPC/alambique/commit/d8a69e68ad3f1fd2a10d4d18df2cccaefb0222fa))
* **nif:** check conversions and ranges of the byte modules ([149c1be](https://github.com/This-Is-NPC/alambique/commit/149c1be3877da9ef8ca2e08fee8b0f238170b9bd))
* **nif:** check the size before the class ([3e73004](https://github.com/This-Is-NPC/alambique/commit/3e730048343adb54181388349e50e085ab138e93))
* **nif:** close a dropped connection's region before the trim ([7f50ecd](https://github.com/This-Is-NPC/alambique/commit/7f50ecd922d0988eb0c7f230af5f72b8f542b540))
* **nif:** document the unsafe blocks of the live read ([5cc6427](https://github.com/This-Is-NPC/alambique/commit/5cc6427e27e6cae044b762d604a4859cbae13fa1))
* **nif:** keep the live db descriptor until SQLite closes it ([1dc2da0](https://github.com/This-Is-NPC/alambique/commit/1dc2da0fb17c9a91c630a80170e49b43b8b6dfc8))
* **nif:** leave a trim due when its budget ran out ([78ca03f](https://github.com/This-Is-NPC/alambique/commit/78ca03f5ec34cfd8188db85180701e220f2f2e5d))
* **nif:** let a trim cycle see the whole range ([93610b9](https://github.com/This-Is-NPC/alambique/commit/93610b90cab0e3c7831c1e46cbd913fc5a13345e))
* **nif:** make two native tests run under Miri and ASan ([9574832](https://github.com/This-Is-NPC/alambique/commit/95748326f57f15a10404d20933e3922cfc16e40b))
* **nif:** read untrusted bytes with checked reads ([7e24942](https://github.com/This-Is-NPC/alambique/commit/7e24942201f1506c284c5c6b3ed45a381220e622))
* **nif:** refuse tables the system cannot give ([ddf0aec](https://github.com/This-Is-NPC/alambique/commit/ddf0aece34204d76461135bc21106be86dccbed7))
* **nif:** return errors instead of expect and unwrap ([84c052f](https://github.com/This-Is-NPC/alambique/commit/84c052f000e7d67a95f5d0abba0439d3a46b05b9))
* **nif:** satisfy clippy and flip a valid header byte ([e70f3d8](https://github.com/This-Is-NPC/alambique/commit/e70f3d84ca703df0eb0873b62f4ec9c2742b64e7))
* **nif:** skip the reflink test under Miri ([6ec82ed](https://github.com/This-Is-NPC/alambique/commit/6ec82eda5478f495c4319f16a64bf877303e4142))
* **nif:** split scan and keep clippy::panic to test-panic ([19dd189](https://github.com/This-Is-NPC/alambique/commit/19dd18948355598a5a5aa623c74ac020454e3232))
* **nif:** warn when a page_arena setting arrives after the load ([2fc8561](https://github.com/This-Is-NPC/alambique/commit/2fc8561f1c6cd5e71420921d8404b56499cbc0c9))
* **replication:** add the missing specs ([e214a35](https://github.com/This-Is-NPC/alambique/commit/e214a35d4211936abbd8b4eff6c313dd9f90b0ca))
* **replication:** bound and clean up the sidecar fetcher ([202be56](https://github.com/This-Is-NPC/alambique/commit/202be567b0fdbcadce4fa52ebe13de111e42fe45))
* **replication:** replace a stale sidecar by its ETag ([c5eb559](https://github.com/This-Is-NPC/alambique/commit/c5eb559934b08f918562bd174a923fef54d53749))
* **rewind:** return :ok from the reconcile steps ([c20c466](https://github.com/This-Is-NPC/alambique/commit/c20c4668167479d779baed10cc35080ffd838381))
* **spec:** align config, node start and foreign write ([2ca1be2](https://github.com/This-Is-NPC/alambique/commit/2ca1be2c7a5d14d0b72652fac318bb429240955c))
* **spec:** mark the raising helpers no_return ([c92a948](https://github.com/This-Is-NPC/alambique/commit/c92a9481b907506a0567768dfc2a5451cdf4cc34))
* **spec:** type the budget flag and script iodata ([5c23bbc](https://github.com/This-Is-NPC/alambique/commit/5c23bbc0344f54b500bc56f583f39ab5220323dd))
* **sqlite:** one unsafe operation per block, checked casts ([afd95d2](https://github.com/This-Is-NPC/alambique/commit/afd95d2517e9a132f989c9062519fd0d90443c0e))
* **sqlite:** split the long tests and reuse main_filename ([0f90218](https://github.com/This-Is-NPC/alambique/commit/0f9021805eb0156993f1a7082b0569939888270c))
* **static:** split feed hand-over, match ignored results ([48813bd](https://github.com/This-Is-NPC/alambique/commit/48813bda4d3b10c813015b566b247249c81d4dd0))
* **stats:** bound shard and nanosecond conversions ([e333421](https://github.com/This-Is-NPC/alambique/commit/e333421e845ecd5983024743e934fb4867eb8845))
* **support:** match results the support code ignored ([769d7f1](https://github.com/This-Is-NPC/alambique/commit/769d7f1a9463da0da25ea3569f5e2e906ca7c6dd))
* **test_panic:** no expect and one unsafe operation per block ([5cf575e](https://github.com/This-Is-NPC/alambique/commit/5cf575eb43932c29609857c6866a2c24deb17096))
* **tla:** fetch the pinned jar from this repository ([748ce8d](https://github.com/This-Is-NPC/alambique/commit/748ce8df24878f7310a23f126c25d4f8c32414d2))
* **vfs:** delegate to the default VFS without expect ([9a04fd9](https://github.com/This-Is-NPC/alambique/commit/9a04fd9a58e598ad9b9d4874883cfd0d7070e8ab))
* **vfs:** split the file open and check the test casts ([73a4fe0](https://github.com/This-Is-NPC/alambique/commit/73a4fe0984a86f4e1ad8eff5e5f262b7f80921ce))
* **wake:** bound the migrations callback ([186eb8b](https://github.com/This-Is-NPC/alambique/commit/186eb8baed2bf5abecd4f3db707c122ac2c2aa0d))
* **wal:** repair the fuzz WAL without indexing ([b4ab737](https://github.com/This-Is-NPC/alambique/commit/b4ab737845256b127b496b6b62703378fa1c1ac4))


### Performance Improvements

* **bench:** give the first write of latency its own id ([6015bea](https://github.com/This-Is-NPC/alambique/commit/6015bea14953b09aa3232e0a015395696eb88576))
* **bench:** measure the hand-over of the feed rows ([514c0bb](https://github.com/This-Is-NPC/alambique/commit/514c0bbf55545c5a7b393aa366a99a8ee0910404))
* **bench:** measure the idle close of a cell ([0197917](https://github.com/This-Is-NPC/alambique/commit/0197917424b907dc162c042528669370c14baede))
* **bench:** measure the refresh of cell options ([61867fa](https://github.com/This-Is-NPC/alambique/commit/61867fa9a5d5362a6d39501eb92f3982b7d73798))
* **bench:** report allocator blocks against carriers ([84b0204](https://github.com/This-Is-NPC/alambique/commit/84b02042b26009dfbe2209a5093ad47dc4e75e50))
* **bench:** report the page arena in the idle close bench ([8f39b1e](https://github.com/This-Is-NPC/alambique/commit/8f39b1ef65dc5ee8f39fee41c7550e3fe119a9a6))
* **bench:** retry busy calls and renew leases faster ([203018e](https://github.com/This-Is-NPC/alambique/commit/203018ee8ab45a6c7dab8b932dcc6cb25ea82a4d))
* **bench:** seed fewer cells at a time ([74995f1](https://github.com/This-Is-NPC/alambique/commit/74995f1ef36d7ac0a81195a27922612d84c7ebce))
* **bench:** set a skew margin the short lease allows ([50a9c37](https://github.com/This-Is-NPC/alambique/commit/50a9c373493ef56f89d4d4a458caadd54331c039))
* **bench:** use a lease the freeze check accepts ([ecf3e92](https://github.com/This-Is-NPC/alambique/commit/ecf3e92fc6adc3e5cbab15de247ef1b3c35fe56d))
* **capture:** read the wal-index in the capture call ([52ffc06](https://github.com/This-Is-NPC/alambique/commit/52ffc0695ac0cabb8787a22539046276f7dc85a3))
* **cell:** write one sidecar at a time per cell ([45981ba](https://github.com/This-Is-NPC/alambique/commit/45981ba3bf1c72cc1235ef1ef323d36e83cac201))
* **replication:** read the sidecars beside the edges ([d3ad4cb](https://github.com/This-Is-NPC/alambique/commit/d3ad4cbe3c742c32a220848b05cc7ec5e295b59d))
* **replication:** write the sidecar after the commit is acknowledged ([7b34785](https://github.com/This-Is-NPC/alambique/commit/7b347852bea78a799d85fdb142bc651f4bc3b7d1))

## [0.18.0](https://github.com/This-Is-NPC/alambique/compare/v0.17.0...v0.18.0) (2026-11-25)


### Features

* **cell:** publish facts in the load array ([ab4edff](https://github.com/This-Is-NPC/alambique/commit/ab4edff64b586efe511ffdfd2ea0a0db49e40ede))
* **cells:** expose facts in cells/2 and facts/2 ([3d5756c](https://github.com/This-Is-NPC/alambique/commit/3d5756c1c6e230467f1836150c3f9fd7d758ef87))
* **native:** count sqlite_memory calls ([1167727](https://github.com/This-Is-NPC/alambique/commit/1167727b1b68b6ff37fd192608d16782ef939e5e))


### Bug Fixes

* **cell:** count the first renewal from the put ([9026853](https://github.com/This-Is-NPC/alambique/commit/902685384fcdd97de5680d028357ed48337ebc54))
* **native:** do not wait for a busy connection memory ([a736864](https://github.com/This-Is-NPC/alambique/commit/a7368647f9e916a03d85a0f4c42ec2e57fad456d))
* **native:** give the mutex try a safety comment ([5d9d2b1](https://github.com/This-Is-NPC/alambique/commit/5d9d2b1acc3ffa916b8b4535ede0cdb2d6baaeeb))

## [0.17.0](https://github.com/This-Is-NPC/alambique/compare/v0.16.1...v0.17.0) (2026-11-25)


### ⚠ BREAKING CHANGES

* **sqlite:** Alambique.Sqlite.open/2 returns {:error, :held_by_cell} for a read-write connection on a file that a cell holds open read-write.
* **sqlite:** a connection from Alambique.Sqlite.open/2 answers {:error, :not_owner} to every process but its opener and the user the opener names with Sqlite.assign/2, interrupt/1 and memory/1 are the opener's, close/1 and checkpoint/1 are refused while a transaction of the library is open, and open/2 takes gated: true.
* **tx:** Tx.execute, Tx.query, Alambique.execute and Alambique.query return {:error, {:multiple_statements, tail}}, with the start of the tail, for text that holds more than one statement. They used to run the first statement and drop the rest.
* **tx:** a transaction function that runs BEGIN, COMMIT, END or ROLLBACK through Tx.execute, Tx.query or Tx.script now gets {:error, :not_authorized} from that call and its transaction goes on, where it used to end the transaction and the write returned {:error, :transaction_ended}. SAVEPOINT, ROLLBACK TO and RELEASE are unchanged.

### Features

* **cell:** collect garbage when a cell goes idle ([c878e44](https://github.com/This-Is-NPC/alambique/commit/c878e4451b56244fb7ef98f0d485e273b98883dc))
* **cell:** shrink the page cache of idle cells ([bc459a2](https://github.com/This-Is-NPC/alambique/commit/bc459a2064ba66011e6295dd01d4feb2ba5fc14a))
* **feed:** choose when published rows are cleaned ([f4340bd](https://github.com/This-Is-NPC/alambique/commit/f4340bd251902f2d348521ae7ff070c406e87aaf))
* **feed:** filter captured operations per table ([b4da5fb](https://github.com/This-Is-NPC/alambique/commit/b4da5fb983650e86e06368d95646610e13754a08))
* **feed:** hand rows to the sender in pieces ([a3dd909](https://github.com/This-Is-NPC/alambique/commit/a3dd90964d4e71758ae2224a1f673416cb9383be))
* **feed:** let the sender read the rows itself ([321d4b6](https://github.com/This-Is-NPC/alambique/commit/321d4b6b406d6fbaa1fc9b1ed4032e52611c37e1))
* **sqlite:** guard the file of an awake cell ([9b4a0bf](https://github.com/This-Is-NPC/alambique/commit/9b4a0bf4ad44368169829b46ed5e44d2127a0611))
* **sqlite:** own and gate the connection of a cell ([59e0e2e](https://github.com/This-Is-NPC/alambique/commit/59e0e2ee6f1e63464564119f53efa8d94385502c))


### Bug Fixes

* **cell:** answer no-op writes during a cleanup ([6c05d90](https://github.com/This-Is-NPC/alambique/commit/6c05d90a63625f83908a9cd70115e033a6406383))
* **cell:** answer reads during a feed cleanup batch ([6606bc0](https://github.com/This-Is-NPC/alambique/commit/6606bc0ad7db6888a102568308065537413bb57f))
* **cell:** honour the checkpoint deadline with orphans ([f643650](https://github.com/This-Is-NPC/alambique/commit/f64365063e5961073960034178e36e041e553d62))
* **cell:** judge a failed write by the WAL position ([d90ba9d](https://github.com/This-Is-NPC/alambique/commit/d90ba9d5812cb771fec7131106c5806aa77beb82))
* **cell:** judge orphan frames before any cleanup ([19c9ecf](https://github.com/This-Is-NPC/alambique/commit/19c9ecfe60582fc84f310a76248838e47921b2e5))
* **cell:** stop on a failed query_only without frames ([e7fe0b0](https://github.com/This-Is-NPC/alambique/commit/e7fe0b0e5765690e24174b43f62006cb35a650df))
* **cell:** stop on a fatal transaction result everywhere ([ae5ee5f](https://github.com/This-Is-NPC/alambique/commit/ae5ee5f7f83c5445e7be2973bcc713273f637421))
* **cell:** stop on frames that no write carries ([424f419](https://github.com/This-Is-NPC/alambique/commit/424f419ed35f82d0e13be0142e077fb9e26186e7))
* **db:** close the connection when the open fails ([176e05f](https://github.com/This-Is-NPC/alambique/commit/176e05f2629e72ac0680a8dd380f4512b2858f06))
* **db:** finish the transaction in one native call ([580f66f](https://github.com/This-Is-NPC/alambique/commit/580f66f198e75f5d1dce27c1434163d1855cc745))
* **db:** run COMMIT alone, then the query_only pragma ([1617c1e](https://github.com/This-Is-NPC/alambique/commit/1617c1edd5d977783ed65c077f9821b3323976b9))
* **db:** stop the cell when a commit or rollback fails halfway ([2ffb11f](https://github.com/This-Is-NPC/alambique/commit/2ffb11f73cd6433650b0743d3b3bd8791a96c399))
* **fault:** do not hand the transaction token to handlers ([24cd8b8](https://github.com/This-Is-NPC/alambique/commit/24cd8b8813c5af786a0150035ae557208d0bc688))
* **feed:** account for orphan frames before a cleanup ([decb147](https://github.com/This-Is-NPC/alambique/commit/decb147f4f4a5d9f295f53e90511e89f6854c9bc))
* **feed:** decode only well-formed rewind markers ([f84978c](https://github.com/This-Is-NPC/alambique/commit/f84978c91c406c86a9ae9f3c2d853937f6b3d69c))
* **feed:** return an error for schema after a rollback ([92f5caa](https://github.com/This-Is-NPC/alambique/commit/92f5caae5a7b97042441d76e12fdec7ba439d875))
* **feed:** skip the trigger check after a timed-out DDL ([41a26da](https://github.com/This-Is-NPC/alambique/commit/41a26da4a28852740d8dbdfbae3e2e7349e64646))
* **ltx:** check frame flags and length ([87491e7](https://github.com/This-Is-NPC/alambique/commit/87491e7def316c89171af8a81fa919004b238187))
* **nif:** compare lazy pages with a keyed hash ([658ef60](https://github.com/This-Is-NPC/alambique/commit/658ef60469427e76bb37faf7c74ff2847dccb47f))
* **nif:** keep the comparison after a late page ([70994ce](https://github.com/This-Is-NPC/alambique/commit/70994ceec756f7e9edc0d3520ffbf4302312ba01))
* **nif:** refuse ATTACH of a held file by inode ([403e123](https://github.com/This-Is-NPC/alambique/commit/403e123873ec19bc852085a1ff50339a5f80a46e))
* **restore:** compare lazy pages with whole objects ([7800ad0](https://github.com/This-Is-NPC/alambique/commit/7800ad07b5570d431887e7557850c1981b706017))
* **sqlite:** end the transaction only with its token ([1a83533](https://github.com/This-Is-NPC/alambique/commit/1a8353327b640cf8042f7549e25f1535142b049e))
* **sqlite:** note the WAL before the begin runs ([7c052cf](https://github.com/This-Is-NPC/alambique/commit/7c052cfe2174bffa27e5f45196631fcd168af161))
* **sqlite:** refuse a checkpoint inside a transaction ([42698ee](https://github.com/This-Is-NPC/alambique/commit/42698ee5cd8fb3a06121f57a1fd0c3cab4b94491))
* **sqlite:** refuse NUL bytes in statement text ([012004a](https://github.com/This-Is-NPC/alambique/commit/012004a06be72d1652af7dc7960b3ea0348affb5))
* **sqlite:** refuse transaction control while one is open ([ce6a2b6](https://github.com/This-Is-NPC/alambique/commit/ce6a2b60db15b7c9b664eab27e277d80d6ab3c05))
* **sql:** keep keywords inside identifiers whole ([44a3e25](https://github.com/This-Is-NPC/alambique/commit/44a3e2593b08dbfb491377cd29b14d062e2770eb))
* **sql:** split scripts where SQLite does ([025b47e](https://github.com/This-Is-NPC/alambique/commit/025b47ed70acde7e4ac21a67642b2962611983fe))
* **store:** give the feed its own breaker state ([fbeb6bb](https://github.com/This-Is-NPC/alambique/commit/fbeb6bb23af074a9180f145200115e11caa62de7))
* **store:** pin ranged reads to the staged object ([0bdad19](https://github.com/This-Is-NPC/alambique/commit/0bdad194189baba05cdd08c677e15c2f0610461b))
* **tx:** decide DDL with the native check ([93042c6](https://github.com/This-Is-NPC/alambique/commit/93042c6bcd9e1dce3334536f7a01134021e3fa5f))
* **tx:** let SQLite delimit the statements of a script ([9c19ad7](https://github.com/This-Is-NPC/alambique/commit/9c19ad77a02c16b5ccf6776196bdc55eb45f322d))
* **tx:** refuse statements once SQLite ended the transaction ([5f43f05](https://github.com/This-Is-NPC/alambique/commit/5f43f05e3a3f62312bfbeade95bcd26d1c0b409b))
* **tx:** refuse text after the first statement ([7e1c4c8](https://github.com/This-Is-NPC/alambique/commit/7e1c4c888b71f4ce71f72ece58918af653e6dbd3))
* **tx:** refuse transaction control in user text ([5d06da9](https://github.com/This-Is-NPC/alambique/commit/5d06da9e222413c4e3e941811c71336a4dfa007a))
* **wake:** fail the wake when the stamp fails ([4c0136d](https://github.com/This-Is-NPC/alambique/commit/4c0136d34c7f4ce9e49012c2ce62c86e1a976ac2))

## [0.16.1](https://github.com/This-Is-NPC/alambique/compare/v0.16.0...v0.16.1) (2026-11-22)


### Documentation

* rewrite the docs as the current code ([31bc72e](https://github.com/This-Is-NPC/alambique/commit/31bc72e8bba0c634fdfb80d00bcd7f67a524f33e))

## [0.16.0](https://github.com/This-Is-NPC/alambique/compare/v0.15.0...v0.16.0) (2026-11-21)


### Features

* **load:** let a wakes round add variants ([c71483d](https://github.com/This-Is-NPC/alambique/commit/c71483df3fc34f40a13b2d01663498b4088e8dcf))
* **load:** set service keys per scenario ([932fd93](https://github.com/This-Is-NPC/alambique/commit/932fd93369f83a927315c495f7112281088023d1))

## [0.15.0](https://github.com/This-Is-NPC/alambique/compare/v0.14.0...v0.15.0) (2026-11-20)


### Features

* **lazy:** let reads wait for the hydration ([93483f0](https://github.com/This-Is-NPC/alambique/commit/93483f080961611b27e0593d07d774798afb74ad))


### Bug Fixes

* **sql:** keep two statement slots on small nodes ([06a939e](https://github.com/This-Is-NPC/alambique/commit/06a939ec6532f060f58bc860dc0d975f60419866))

## [0.14.0](https://github.com/This-Is-NPC/alambique/compare/v0.13.0...v0.14.0) (2026-11-19)


### Features

* **compaction:** cap the release compactions of a node ([8e82671](https://github.com/This-Is-NPC/alambique/commit/8e82671fdb69f251653b0df614662f222a556f9b))
* **compaction:** compact idle and evicted releases ([fa3853b](https://github.com/This-Is-NPC/alambique/commit/fa3853b2c660d18b4ebab432a7bcf3fe5d28861d))
* **s3:** bound the wait for a pooled connection ([2015414](https://github.com/This-Is-NPC/alambique/commit/2015414e34b475234b303d445cc670d77af6cb00))


### Performance Improvements

* **compaction:** fetch a merge's inputs in one wave ([1bd1e63](https://github.com/This-Is-NPC/alambique/commit/1bd1e635864af615ded0226aa29f21ec4895199e))
* **compaction:** run the merges of a level in parallel ([3e232c5](https://github.com/This-Is-NPC/alambique/commit/3e232c58513c881c81607c1810d337847cb4abde))

## [0.13.0](https://github.com/This-Is-NPC/alambique/compare/v0.12.0...v0.13.0) (2026-11-18)


### Features

* **admission:** report why a wake is overloaded ([6af531a](https://github.com/This-Is-NPC/alambique/commit/6af531a3837e00b0bf5bbe457619056a7e178d68))
* **move:** take a release deadline per call ([0758e39](https://github.com/This-Is-NPC/alambique/commit/0758e39adfd64ad0c7c10362388c73bb9aaf962f))


### Bug Fixes

* **compaction:** keep budget cuts out of the breaker ([ceb1260](https://github.com/This-Is-NPC/alambique/commit/ceb1260a670052ff0f6eeee8956d6d4cf1f87698))
* **compaction:** keep merges when the budget ends ([8f85423](https://github.com/This-Is-NPC/alambique/commit/8f854230dd18580d065d6366e69bf2a593c9e23d))
* **readme:** mark the version on one line ([c47a534](https://github.com/This-Is-NPC/alambique/commit/c47a53421ebfff44102cd52525ad7f47f8365e44))

## [0.12.0](https://github.com/This-Is-NPC/alambique/compare/v0.11.0...v0.12.0) (2026-11-18)


### Features

* **load:** bound every case with a timeout ([cd2d0ba](https://github.com/This-Is-NPC/alambique/commit/cd2d0ba056d14026ea10ae538e82312c82b5d150))
* **load:** read a load round from a TOML file ([51eda71](https://github.com/This-Is-NPC/alambique/commit/51eda71cae30d729cca831e3746ce209f4d6baa0))
* **load:** run a round on a remote host ([0fc8b80](https://github.com/This-Is-NPC/alambique/commit/0fc8b80d5ef0904cdc21d4056db4393f8642f48a))
* **load:** run the load test from a round file ([ba0f92c](https://github.com/This-Is-NPC/alambique/commit/ba0f92c756336f301061573fe07b43f0905d668d))


### Bug Fixes

* **load:** read the rust pin in its table form ([0b57032](https://github.com/This-Is-NPC/alambique/commit/0b57032227da767e641e167ec2a582ba2a720fe5))
* **query:** make a cell cache dir without mkdir_p ([92af423](https://github.com/This-Is-NPC/alambique/commit/92af423ea4c7544a1c2d1d30701e86d868c0a80b))

## [0.11.0](https://github.com/This-Is-NPC/alambique/compare/v0.10.2...v0.11.0) (2026-11-16)


### ⚠ BREAKING CHANGES

* **placement:** an instance now refuses to start with a prefix that has a leading or trailing slash, an empty segment (a//b), a "." or ".." segment, or a control character. A deployment that used such a prefix cannot open its old data through the library, because the old location is itself refused, so the move and restore paths cannot read it either. It must copy the objects to a valid prefix with the store's own tools and point the instance at the new prefix, or start on a fresh prefix.

### Features

* **membership:** add members/1 and preferred/2 ([44090c8](https://github.com/This-Is-NPC/alambique/commit/44090c8aba38c77578649a8f22798fb6b81f8b70))
* **membership:** emit a telemetry event on change ([4b3c78e](https://github.com/This-Is-NPC/alambique/commit/4b3c78ea02ff4df132c93197d487dccb356aea1a))
* **move:** add only_if_idle to move/4 ([d702be9](https://github.com/This-Is-NPC/alambique/commit/d702be92a87c9d6c7641a7e6f31d9f4c7305d93f))


### Bug Fixes

* **compaction:** never write an object over the read cap ([6337f77](https://github.com/This-Is-NPC/alambique/commit/6337f771a793e822017870c0699715c05f162ea8))
* **lazy:** check the checksum of small files first ([6b3e95c](https://github.com/This-Is-NPC/alambique/commit/6b3e95c706f98ed808ef92a6d028ba1ecdf98445))
* **lazy:** hold writes until the hydration is verified ([9237145](https://github.com/This-Is-NPC/alambique/commit/92371458b17d8d37f824cb416958566ebebfe4b7))
* **lease:** refuse a lease of another cell ([0114925](https://github.com/This-Is-NPC/alambique/commit/0114925071af3d1116c80ba06091f99bcc9218b5))
* **ops:** conceal the store and check the cell ([374f88b](https://github.com/This-Is-NPC/alambique/commit/374f88b78fe3fc1f6c737d4edaa48f6666500618))
* **placement:** reject unsafe prefixes ([bdfb0b7](https://github.com/This-Is-NPC/alambique/commit/bdfb0b750776b3068fbc154d4577b6f0347c48e9))
* **store:** cap the size of every bucket read ([1382ee3](https://github.com/This-Is-NPC/alambique/commit/1382ee3ad6cd0a837fbc73fd4eb7968f24cd9ea6))
* **store:** redact S3 error bodies ([126d025](https://github.com/This-Is-NPC/alambique/commit/126d0253fad2a0b16ac8ef576e7f9f357e60e090))
* **store:** refuse a store without conditional writes ([949d99a](https://github.com/This-Is-NPC/alambique/commit/949d99a7990956940bde53b32406688a163a541e))
* **testkit:** start epmd before going distributed ([63f225d](https://github.com/This-Is-NPC/alambique/commit/63f225d29827c112927cc61b03fe9fb5f5c664cd))
* **trash:** tie the manifest cell to its key ([a07f212](https://github.com/This-Is-NPC/alambique/commit/a07f2121b1aa640eee7f8ef44bd93f068729198a))
* **wake:** renew a lease a slow wake used up ([6cdb4d3](https://github.com/This-Is-NPC/alambique/commit/6cdb4d3b265cb24de5b4831ca96c981a8104dd29))

## [0.10.2](https://github.com/This-Is-NPC/alambique/compare/v0.10.1...v0.10.2) (2026-11-16)


### Bug Fixes

* **cell:** stop reporting a stopped cell as the owner ([093a13b](https://github.com/This-Is-NPC/alambique/commit/093a13b173812e409deb3c4ade0b0c7e18a234f7))

## [0.10.1](https://github.com/This-Is-NPC/alambique/compare/v0.10.0...v0.10.1) (2026-11-15)


### Bug Fixes

* **breaker:** say what a store crash was ([8b9525f](https://github.com/This-Is-NPC/alambique/commit/8b9525faa31a053a514178baf27bc7a03cf3f7fc))
* **testkit:** do not time out calls to the store ([ab7e9d1](https://github.com/This-Is-NPC/alambique/commit/ab7e9d1981c31b082517fe0c2f8db413a16f1ee9))

## [0.10.0](https://github.com/This-Is-NPC/alambique/compare/v0.9.0...v0.10.0) (2026-11-15)


### ⚠ BREAKING CHANGES

* **config:** an explicit check_timeout_ms above the bound, or a lease_ttl_ms close to twice skew_margin_ms, is refused at start.

### Features

* **bench:** add breaker under local overload ([cb9fb40](https://github.com/This-Is-NPC/alambique/commit/cb9fb40e764c4cde1d5ca40e0ceecea2c1ec6a27))


### Bug Fixes

* **breaker:** count only failures of the store ([3993cf1](https://github.com/This-Is-NPC/alambique/commit/3993cf14f35ab2bdf6f7c21a4bde31339c3a5ca4))
* **cell:** do not kill marker checks at 50 ms ([b20ef5b](https://github.com/This-Is-NPC/alambique/commit/b20ef5b4bd25caee7097ba6749daf887739ce832))
* **config:** bound check_timeout_ms by the lease ([0adbdd3](https://github.com/This-Is-NPC/alambique/commit/0adbdd3e10ae584cf6f79c324be9da29ec27b93e))

## [0.9.0](https://github.com/This-Is-NPC/alambique/compare/v0.8.0...v0.9.0) (2026-11-14)


### ⚠ BREAKING CHANGES

* **compaction:** compaction: [batch_factor:] is no longer an option. [:alambique, :compactor, :tick] is emitted when the passes of a busy period end, with the passes started in it as cells.

### Features

* **bench:** saturate the writer and audit the GETs ([55616c3](https://github.com/This-Is-NPC/alambique/commit/55616c30d0fbe82b9494c36e7f11cd3254c4baef))
* **compaction:** compact the tail on graceful release ([db90efd](https://github.com/This-Is-NPC/alambique/commit/db90efd21b18492d0cd1584817fea3baa16f0688))
* **telemetry:** add store time and reductions to wake ([b5f61c9](https://github.com/This-Is-NPC/alambique/commit/b5f61c9b3ab380d895ea1b1f8152988ec0016f27))


### Bug Fixes

* **compaction:** start passes as slots free ([8a1d514](https://github.com/This-Is-NPC/alambique/commit/8a1d514c9e352844e8f3867f4f942943c11e554e))
* **drain:** bound release compaction by the call ([016e5b8](https://github.com/This-Is-NPC/alambique/commit/016e5b836cf6d62d70a2b15be822d7a0c6d1822c))

## [0.8.0](https://github.com/This-Is-NPC/alambique/compare/v0.7.1...v0.8.0) (2026-11-14)


### Features

* **api:** tell whether a cell is waking in load ([aa87772](https://github.com/This-Is-NPC/alambique/commit/aa87772773f7f904131f94bf32120b6a39ae1885))


### Bug Fixes

* **compaction:** skip blocks a higher level holds ([e598ed9](https://github.com/This-Is-NPC/alambique/commit/e598ed994f4f89cb055cd1cd80db4e41ffd06939))

## [0.7.1](https://github.com/This-Is-NPC/alambique/compare/v0.7.0...v0.7.1) (2026-11-14)


### Bug Fixes

* **compaction:** wake the compactor at the chain cap ([8512107](https://github.com/This-Is-NPC/alambique/commit/85121077f54b6f275bd0e6587d80611da5ef4aa2))
* **restore:** reuse the heads of a lazy attempt ([92f1d92](https://github.com/This-Is-NPC/alambique/commit/92f1d92da671704cfdab033f20669e3419aa102c))


### Performance Improvements

* **bench:** add a node swap under load ([a897b77](https://github.com/This-Is-NPC/alambique/commit/a897b77220b3c69eee53dd358d1ddf56dc729e20))
* **bench:** restore many cells at once ([99090c6](https://github.com/This-Is-NPC/alambique/commit/99090c6a2e7b614d1900e8535ec88dd1ce346b00))
* **bench:** restore through SeaweedFS and a delay proxy ([138c67a](https://github.com/This-Is-NPC/alambique/commit/138c67a72471417d35201a5ba751c35b19f1e1f5))
* **restore:** index the chain by start TXID ([bcc701c](https://github.com/This-Is-NPC/alambique/commit/bcc701cd54a81558891831ac1ee75d0249645d7f))
* **restore:** keep the listing out of read-ahead tasks ([d75d687](https://github.com/This-Is-NPC/alambique/commit/d75d6876a60603e8ee74d95c582d2994f513b73d))
* **s3:** add pool_size, default 256 ([33ada8f](https://github.com/This-Is-NPC/alambique/commit/33ada8f7bc59b359a23bb970942a15fd88751738))

## [0.7.0](https://github.com/This-Is-NPC/alambique/compare/v0.6.1...v0.7.0) (2026-11-14)


### Features

* **compaction:** force a pass above a chain cap ([a31ea30](https://github.com/This-Is-NPC/alambique/commit/a31ea30325566bc6e7da56d4b08dbb5168f7dd1d))


### Bug Fixes

* **compaction:** pick the longest-waiting cells first ([1ec185f](https://github.com/This-Is-NPC/alambique/commit/1ec185fb52816c930b1245eaed85db46c99bd49d))


### Performance Improvements

* **bench:** measure restore by fetch concurrency ([addfbff](https://github.com/This-Is-NPC/alambique/commit/addfbffc4dec55673f6c8bce6976677bce46ccde))
* **restore:** refill the read-ahead as budget frees ([e529b9e](https://github.com/This-Is-NPC/alambique/commit/e529b9eb8f1fc35af7a775113def863a62c0e0de))

## [0.6.1](https://github.com/This-Is-NPC/alambique/compare/v0.6.0...v0.6.1) (2026-11-13)


### Bug Fixes

* **native:** use try_update, declare the Rust version ([bd7909b](https://github.com/This-Is-NPC/alambique/commit/bd7909b19d990a3a3fc87e1e9b23db9c462b63bb))

## [0.6.0](https://github.com/This-Is-NPC/alambique/compare/v0.5.0...v0.6.0) (2026-11-13)


### Features

* **breaker:** report the breaker status ([9396ae6](https://github.com/This-Is-NPC/alambique/commit/9396ae6a8cd2da6ed197e02acda86c22be393f74))
* **nodes:** add the node registry in the store ([abe77c9](https://github.com/This-Is-NPC/alambique/commit/abe77c9094abb5c9d8cb3e20c2169802234a6334))
* **ops:** accept AWS settings in the mix tasks ([449bbf1](https://github.com/This-Is-NPC/alambique/commit/449bbf1958ac42f8b87ca27eafb86924729e4d70))
* **registry:** keep the node in the registry ([7a45bf2](https://github.com/This-Is-NPC/alambique/commit/7a45bf23b3625b66defaa518a2dca37aebd2e705))
* **s3:** accept AWS endpoint and renewable credentials ([d1c8032](https://github.com/This-Is-NPC/alambique/commit/d1c80320653d414a0f08b999eede10e1f6d0c6c7))

## [0.5.0](https://github.com/This-Is-NPC/alambique/compare/v0.4.0...v0.5.0) (2026-11-13)


### ⚠ BREAKING CHANGES

* **restore:** the restore option prefetch_bytes is removed; use max_inflight_bytes.

### Features

* **cell:** retry a failed upload while leased ([72bb0f1](https://github.com/This-Is-NPC/alambique/commit/72bb0f13d4fc9bd315e75698456165fa18c720c6))
* **restore:** cap the bytes a restore holds ([9be3b13](https://github.com/This-Is-NPC/alambique/commit/9be3b13d23e5bff65d5807416a1804cf2587f017))
* **router:** add owner lookup from peer registries ([ba9baee](https://github.com/This-Is-NPC/alambique/commit/ba9baeeba1bd60dbc054bf0a81847c687387b0ca))
* **router:** back off the lease read of a failing store ([801ec32](https://github.com/This-Is-NPC/alambique/commit/801ec323c682beedfb1f877fad393e767fbb71f0))
* **store:** add a circuit breaker and max_attempts ([c27f96e](https://github.com/This-Is-NPC/alambique/commit/c27f96e9870d29e0d932f956b9e36428674b2490))
* **wake:** back off wakes that fail on the store ([4cc09a9](https://github.com/This-Is-NPC/alambique/commit/4cc09a9b1108a51bbe5b036c569994b655783c76))


### Bug Fixes

* **lease:** renew through a breaker that is open ([233a5f0](https://github.com/This-Is-NPC/alambique/commit/233a5f0d3ef5581ec7b840c65bdaee7ea5c87497))
* **router:** let take_over end the wake backoff ([7d9cd3f](https://github.com/This-Is-NPC/alambique/commit/7d9cd3f9c5919df5031d6d1d1c075c3d7c985fa2))
* **wake:** read the store only after the lease ([dfc98fb](https://github.com/This-Is-NPC/alambique/commit/dfc98fb0d343167a88b19a54bae0d68548f7bd4a))

## [0.4.0](https://github.com/This-Is-NPC/alambique/compare/v0.3.1...v0.4.0) (2026-11-12)


### Features

* **admission:** queue wakes above max_wakes ([0c26fc3](https://github.com/This-Is-NPC/alambique/commit/0c26fc34b32fd46a2d99e4df20e576e2de9f1957))
* **cell:** add Alambique.checkpoint/3 for awake cells ([18b2be1](https://github.com/This-Is-NPC/alambique/commit/18b2be156cac001e03fd3981979af31093fd006f))
* **cells:** list last use and wal size ([9e7cbf3](https://github.com/This-Is-NPC/alambique/commit/9e7cbf30db24dfc9dd8e6195a94c421b1b05ee76))
* **native:** report a full disk by its code ([c160ab9](https://github.com/This-Is-NPC/alambique/commit/c160ab98b54439136a5d4f01ff10a9b074f645f2))
* return {:error, :disk_full} for a full disk ([af6a308](https://github.com/This-Is-NPC/alambique/commit/af6a308afd732a4e0dcaf782ae3521bee545648a))
* **wal:** add a node budget for the WAL files ([499abe5](https://github.com/This-Is-NPC/alambique/commit/499abe50cd50eb3b4e47fcd37c1973b004260f06))


### Bug Fixes

* **admission:** free a wake slot when its caller dies ([7d14ff7](https://github.com/This-Is-NPC/alambique/commit/7d14ff73f09ac68f81365a1393cb19343e81cf7a))
* **admission:** never wake above max_wakes ([0540d22](https://github.com/This-Is-NPC/alambique/commit/0540d22919cf42b934716505f1d7e037337fa184))
* **cell:** report a full disk when the wake makes its dir ([08e1a81](https://github.com/This-Is-NPC/alambique/commit/08e1a81ae30388f48dc6c04a8bbc6c5724da255b))
* **load:** list the variant once in the command ([deb31c5](https://github.com/This-Is-NPC/alambique/commit/deb31c58c0d5155895071e9a21ceb94fd3f0b45f))
* **load:** treat store 5xx near the limit as full ([419ded3](https://github.com/This-Is-NPC/alambique/commit/419ded3ff9e499e253ae23fd8e21d11d98cfd742))
* **query:** report a full disk on the replica ([5de3ef9](https://github.com/This-Is-NPC/alambique/commit/5de3ef9f9759538489fcd9c7d3d66449a13c14c9))


### Performance Improvements

* **feed:** save the feed time in the feed table ([7be9cdb](https://github.com/This-Is-NPC/alambique/commit/7be9cdbc047286460254e498669e00d8b4074cc0))

## [0.3.1](https://github.com/This-Is-NPC/alambique/compare/v0.3.0...v0.3.1) (2026-11-12)


### Bug Fixes

* **cell:** check the freeze marker once per renewal ([c106d92](https://github.com/This-Is-NPC/alambique/commit/c106d92f259f854a74d57cdd5a29ff64552deff8))
* **load:** fetch and compile the driver first ([df7432f](https://github.com/This-Is-NPC/alambique/commit/df7432fc3cd00e5f9f0fc611b84c87e18446d0f3))


### Performance Improvements

* **query:** cap a query at a share of the slots ([106bfa4](https://github.com/This-Is-NPC/alambique/commit/106bfa473c56d394940959e27dc88ac460be617b))
* **query:** list both levels of a cell together ([5211fb8](https://github.com/This-Is-NPC/alambique/commit/5211fb8e003743438d7c765d8cbb107ade8ab50b))
* **query:** make the default concurrency 16 ([25adae2](https://github.com/This-Is-NPC/alambique/commit/25adae20745ff4417ce21c5eb298aeea6162d7d5))

## [0.3.0](https://github.com/This-Is-NPC/alambique/compare/v0.2.0...v0.3.0) (2026-11-11)


### Features

* **sql:** let a call lower its statement deadline ([90ea5f7](https://github.com/This-Is-NPC/alambique/commit/90ea5f7304237b3e3628d8b3b6b4c534beb86517))


### Bug Fixes

* **admission:** hibernate the lru cell at max_cells ([af2dc19](https://github.com/This-Is-NPC/alambique/commit/af2dc19486bea2c031d5f0575695f8c83f2b8881))
* **admission:** take max_pending places atomically ([336968c](https://github.com/This-Is-NPC/alambique/commit/336968cd9d635b55d054449fb991e1fff24f2ad6))
* **cell:** drop calls whose caller gave up ([033ec41](https://github.com/This-Is-NPC/alambique/commit/033ec41918f3c7209c5d2edef1493ac9a2984127))
* **feed:** keep object keys in commit order ([69f30d2](https://github.com/This-Is-NPC/alambique/commit/69f30d20f37a86599d653c20177cc6de2364280c))
* **instance:** refuse a case-insensitive data_dir ([7d71c16](https://github.com/This-Is-NPC/alambique/commit/7d71c16f0d0603c0969092beeabf37b43fe8163f))
* **instance:** refuse a data_dir held by another ([a37f81f](https://github.com/This-Is-NPC/alambique/commit/a37f81fa896fdc4c67995e1bd9bb9768798166ce))
* **query:** refresh a replica without reading it ([045fb0e](https://github.com/This-Is-NPC/alambique/commit/045fb0e901d7131a6f50eaee06e4de2139d02c6b))
* **query:** remove cache files of the old name ([314cda1](https://github.com/This-Is-NPC/alambique/commit/314cda193cf2bef2f738583cd7d2a80a9b67b49d))
* **relocate:** drop stray cleanup markers ([b3e66d4](https://github.com/This-Is-NPC/alambique/commit/b3e66d4bc6889979bd35fe68d4c7118350e357a1))
* **relocate:** rediscover cleanups after a restart ([f987077](https://github.com/This-Is-NPC/alambique/commit/f9870774c79c418ecb48e0255370a84215a1dcf5))
* **replication:** kill store calls at the deadline ([126d0dd](https://github.com/This-Is-NPC/alambique/commit/126d0dd096a41eb9a928f01f84e20e138c333b33))
* **sql:** bound migrations, scripts and own statements ([491c015](https://github.com/This-Is-NPC/alambique/commit/491c015f43062a766ac9f18353160f8e123eee1e))
* **sql:** limit concurrent user statements per node ([c75b4c0](https://github.com/This-Is-NPC/alambique/commit/c75b4c052f058452f9808d61b5437f8288844a8f))
* **store:** bound the lease and feed requests ([ce7affb](https://github.com/This-Is-NPC/alambique/commit/ce7affb5aa5abd550a3fcd6d08a8412b67314ec6))


### Performance Improvements

* **replica:** poll idle replicas less often ([67178d2](https://github.com/This-Is-NPC/alambique/commit/67178d2bd0cb07b40f52ef19d77e76b84420bdec))

## [0.2.0](https://github.com/This-Is-NPC/alambique/compare/v0.1.0...v0.2.0) (2026-11-11)


### Features

* **drain:** add a deadline for the whole drain ([55dda59](https://github.com/This-Is-NPC/alambique/commit/55dda595f785df18d43257fdafc327d9da3224df))
* **drain:** add telemetry and drain_status/1 ([65335a2](https://github.com/This-Is-NPC/alambique/commit/65335a253aca2eb82a5480054a96b4a95de963fd))


### Bug Fixes

* **cell:** report a failed lease release ([9bbd40f](https://github.com/This-Is-NPC/alambique/commit/9bbd40fd7f9732b3c70de3751f0afbc712ded5d7))
* **lease:** fence same node_id with an incarnation ([9d4eae7](https://github.com/This-Is-NPC/alambique/commit/9d4eae7dd3bd5406cbf31081660cbc81e31dd175))

## 0.1.0 (2026-11-05)

First release.

### Storage and replication

* Cells are SQLite databases, one file each. A write is acknowledged only after its transaction is durable in the store.
* Committed changes replicate as LTX files, the format Litestream 0.5 writes, with pipelined commits and a checksum chain.
* A cell restores from the store, lazily page by page for large databases, so the first query does not wait for the whole download.
* Compaction merges small segments into larger ones and snapshots. Retention keeps a restorable window, seven days by default, and deletes what falls out of it after a grace period.
* SQLite is bundled in the native library, so a host application needs no separate SQLite package.
* Store credentials stay out of crash reports and errors. A panic in the native layer does not stop the VM.

### Routing and leases

* A cell is awake on one node at a time under a lease taken with conditional writes. The lease epoch fences writes from an older owner.
* A call on any node is forwarded to the owner. A cell nobody owns wakes on the node that rendezvous hashing prefers.
* `take_over/4` fences an owner at once when a failure detector suspects it. `move/3`, `hibernate/2`, `drain/1` and `join/1` support planned changes of owner.
* Placement modules decide where each cell lives and how cell ids look. `relocate/4` moves a cell between locations under a fence and deletes the old objects after a grace period.
* Writes whose outcome is unknown answer `{:error, :outcome_unknown}`. Idempotent calls can be retried safely.
* Admission limits (`awake: [max_cells:, max_wakes:, max_pending:]`, `max_bytes`) keep a node from running out of memory and answer `:overloaded` or `:busy`.
* Read replicas on other nodes answer reads with a bounded lag.

### Schema

* Forward-only migrations run at wake. Code serves cells one schema version ahead, so old and new releases run together. `mix alambique.check_deploy` checks a rollout against the store.
* `Alambique.Tx.script/2` runs several schema statements in one transaction.

### Change feed

* Every row change is published on a per-cell change feed that consumers read from a stored position, without listing cells. Delivery is at least once.
* Feed objects are JSON compressed with zlib and can hold several batches. Retention deletes them after seven days by default.
* `Alambique.Feed.Producer` reads the feed for Broadway, an optional dependency.

### Rewind and cross-cell queries

* `Alambique.position/3` and `Alambique.rewind/4` return a cell to an earlier state atomically, and the feed tells consumers about it.
* `Alambique.Query` runs read-only SQL over many cells without waking them.

### Operations

* `mix alambique.inspect`, `restore`, `freeze`, `unfreeze`, `move`, `relocate`, `cleanup` and `check_deploy` work on cells and the store.
* A cell whose crash stopped the VM is frozen by quarantine. An optional background scrub restores sampled cells to check their data.
* A local cache of restored files bounds the disk a node uses.

### Observability

* Telemetry events cover calls, commits, wakes, replication, compaction, the feed and the native layer. See `docs/telemetry.md`.

### Test kit

* `alambique_testkit` provides an in-memory store with fault injection, a manual clock, a clock with skew, a peer-node cluster helper and crash points.
* The repository checks the native code with unit tests, fuzz targets, Miri and sanitizers, and the lease and commit protocol with a TLA+ model.
