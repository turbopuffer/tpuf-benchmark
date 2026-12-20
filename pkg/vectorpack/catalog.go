// Package vectorpack reads a reproducible split of public passage embeddings.
package vectorpack

const (
	WikiID       = "wiki-qwen3-v1"
	wikiDataset  = "Sherlock-Comms/wikipedia-en-2026-07-01-qwen3-embed-4b"
	wikiRevision = "92699a4a1fb267a0d8c8a6b45259fbb8b1d498b2"
	header       = 128
	rowBytes     = 1024 * 2
	bank         = 8192
)

type shard struct {
	path   string
	rows   int
	sha256 string
}

// Order and row splits are part of WikiID. Hashes are the LFS SHA-256s.
var wiki = []shard{
	{"enwiki-2026-07-01-p83232764p83590118/vecs_gpu0.npy", 10240, "e0a600539bc4a11d08ada188c893bb3dacb5b4a7207f3ba24ad76f56b21f466e"},
	{"enwiki-2026-07-01-p83232764p83590118/vecs_gpu1.npy", 10496, "23df404485da8b5fd119e0427f3d1ae603b83e7f25ce49cc682406a333ab9827"},
	{"enwiki-2026-07-01-p83232764p83590118/vecs_gpu2.npy", 20865, "3eeece7279005578a51e036fe986493865ddf2a1c773b661780acd94bcc2d2e8"},
	{"enwiki-2026-07-01-p69367683p73796356/vecs_gpu0.npy", 156416, "9c66727536c24c632a36cd15a388c8d727593d7d84321dbb3e574db8da9efea9"},
	{"enwiki-2026-07-01-p65058434p69367682/vecs_gpu0.npy", 158720, "0b894b6b00b6d772433b0513095064e4d3b642a01108d689cf6d058bca0834c3"},
	{"enwiki-2026-07-01-p69367683p73796356/vecs_gpu1.npy", 159488, "d4290fa6053f720e918b3e4f6d4b897371e3e25a317904164daaed5125f08b2c"},
	{"enwiki-2026-07-01-p65058434p69367682/vecs_gpu1.npy", 162304, "343b4fede779173e4f40101aabbb2fa114f5dea7e7efd8e0f2fb2c848d3861b3"},
	{"enwiki-2026-07-01-p60523479p65058432/vecs_gpu0.npy", 162472, "c2dcdb4940207a96da89ec2a8111926e58625d82ad75183f192ad422be83730d"},
	{"enwiki-2026-07-01-p55755357p60523478/vecs_gpu0.npy", 169984, "745ae265cbe4004fe99bde79fa575cdd16f3110158d2e7eddd644e0925b6fe42"},
	{"enwiki-2026-07-01-p73796358p78432142/vecs_gpu0.npy", 172032, "c93cf5176f815b72e79b545a77e13ba60014aefc91de94fedd36adf58fe7613e"},
	{"enwiki-2026-07-01-p60523479p65058432/vecs_gpu1.npy", 172544, "dc9bc978fe4e1c637b4f9ec093184f05f8ed678b174ac415a1bd31c40e39ca4f"},
	{"enwiki-2026-07-01-p78432143p83232763/vecs_gpu0.npy", 172800, "0c7f498a7b73c358148cfdd2067d2689c0a39b1dd766eb48581e498a393254cf"},
	{"enwiki-2026-07-01-p73796358p78432142/vecs_gpu1.npy", 173824, "0c9cd16dd061d6a32558cd0d1f1f59da39f0bcd3e44a9a010b9a8db7a221ff02"},
	{"enwiki-2026-07-01-p45501699p50570415/vecs_gpu0.npy", 173963, "0afa5ed46e2db08f3022853fc720e8dccdec70642914cb56bdfed7fb455b19c3"},
	{"enwiki-2026-07-01-p78432143p83232763/vecs_gpu1.npy", 175360, "915f1b126e53266d957bce9bdcec6d50a377162f13147889f15744ee1315d85b"},
	{"enwiki-2026-07-01-p55755357p60523478/vecs_gpu1.npy", 183316, "16ae13188585b41f10b68254064affb7b750c3b3baf948ca7caafcbdecce2159"},
	{"enwiki-2026-07-01-p50570416p55755356/vecs_gpu0.npy", 187136, "a4261049ce4f40d884c1482520d89d7920f95c7ac8d90ce5d127d4b93b83fa19"},
	{"enwiki-2026-07-01-p45501699p50570415/vecs_gpu1.npy", 192768, "e0d011bedfef46080460a2ce7c8edb43cc2b5c2d4355ee598d3000cb68e26cad"},
	{"enwiki-2026-07-01-p50570416p55755356/vecs_gpu1.npy", 206080, "df15e0f6982f8223eafe54b4d667d3c5c89323deae6006f9cf5873611c598fcd"},
	{"enwiki-2026-07-01-p40740325p45501698/vecs_gpu0.npy", 209152, "9fcfa5be759bb4e9215de9b4fe93c5b8667faeaa415ca18180ece5ad7a5039c6"},
	{"enwiki-2026-07-01-p40740325p45501698/vecs_gpu1.npy", 212224, "5fca924b18e056318e9506d1e978b95ca4ab41843e0b7702e9c0c6a60a80f78b"},
	{"enwiki-2026-07-01-p30665212p35562460/vecs_gpu0.npy", 219904, "318cfbfe65fff6674220c5c595c1249de006a8f60d58d90dbbbbcdbd0fafd752"},
	{"enwiki-2026-07-01-p25200124p30665211/vecs_gpu0.npy", 221696, "d533c02e9cdaf88e2d2468a3014f4f89964adaf181c4232e6ed397e3ca19d3aa"},
	{"enwiki-2026-07-01-p30665212p35562460/vecs_gpu1.npy", 224256, "1c45462f767853afb27d8df89a0499581d7bf5ee3f328d706e30b70897f0279a"},
	{"enwiki-2026-07-01-p35562462p40740324/vecs_gpu0.npy", 229632, "c3ab42f08cc0fab063a4bae41b6ec929c45590c6017457b909160ff832c77a0a"},
	{"enwiki-2026-07-01-p35562462p40740324/vecs_gpu1.npy", 234429, "28122500d18fdbd632ec2ac14664cccda8710794a325a5f2fd899c0f71a0e76b"},
	{"enwiki-2026-07-01-p20092820p25200123/vecs_gpu0.npy", 238592, "d50614a232208cf91fb5d89423da5428001de9db085b697ce5c909a25f1151a3"},
	{"enwiki-2026-07-01-p14370076p20092818/vecs_gpu0.npy", 240896, "f91456d3b1f9d5e30317f2c8f4b91258ead3693d60aaaae7aadd8f5ddcba447b"},
	{"enwiki-2026-07-01-p25200124p30665211/vecs_gpu1.npy", 242944, "5038d2d312e250bf3934848e30cbeb42cfdc4a97229afea9b098b6774bb428d7"},
	{"enwiki-2026-07-01-p20092820p25200123/vecs_gpu1.npy", 266398, "9e33d36595d7fbd56e48e425c0a876bfc6e4d28c29fe637dc1be73f2ca464ed0"},
	{"enwiki-2026-07-01-p14370076p20092818/vecs_gpu1.npy", 281088, "d80ca175f590423fd92b1ba75f04447f984f9e025da0132da07a999d18e974c1"},
	{"enwiki-2026-07-01-p9093926p14370073/vecs_gpu0.npy", 286976, "517c385d4380c24d9ad88ead289968033e554fd7dce12666d49429bd659f9414"},
	{"enwiki-2026-07-01-p69367683p73796356/vecs_gpu2.npy", 308442, "332a7f4fde6d2668983fa964f6172c26a8fcf5c93d3c1c6151cf987dcac9d96e"},
	{"enwiki-2026-07-01-p9093926p14370073/vecs_gpu1.npy", 308788, "8c51ca57840566a0419cd7f3302cd69399ef3043bddcefd35e0d3839765d3b30"},
	{"enwiki-2026-07-01-p65058434p69367682/vecs_gpu2.npy", 312573, "63193bb215a38ef01b2863b39f0da85c21f4b4a6f8dd152d032333fe216492d8"},
	{"enwiki-2026-07-01-p60523479p65058432/vecs_gpu2.npy", 334592, "fd1e60efb8618f13623f10e4d85111a18668a2970e92f37d4f3b31f5e497109f"},
	{"enwiki-2026-07-01-p4535458p9093924/vecs_gpu0.npy", 335872, "2895cf8d6a59a02ab439cf8883b3c79e3b3635a2ea3446c7a180094044681566"},
	{"enwiki-2026-07-01-p73796358p78432142/vecs_gpu2.npy", 336868, "dd0ac288f81a475b308943df021c93e3fbea2d64508a9007a404fef0c9e3164e"},
	{"enwiki-2026-07-01-p78432143p83232763/vecs_gpu2.npy", 341933, "1cdfc10e1b32b263f11b0200adc7dc3ef78934cde65d7ff5117de71d094c7a4d"},
	{"enwiki-2026-07-01-p4535458p9093924/vecs_gpu1.npy", 359814, "200a5ea573b970dc7704d6264371d7db543ba7f775ff04e7433b5040d10f0ccf"},
	{"enwiki-2026-07-01-p55755357p60523478/vecs_gpu2.npy", 360704, "65ab21eba6831918be61e06fd8937bfa0fea26b51f617059fad273b7cf5c2f43"},
	{"enwiki-2026-07-01-p45501699p50570415/vecs_gpu2.npy", 375808, "c16695af8c26c09edbe5aca169609e09182fe67855f8798338a13e33cddb6a4a"},
	{"enwiki-2026-07-01-p50570416p55755356/vecs_gpu2.npy", 402685, "ef41ad19a14e7691c8f867cc8709fbe3d80940f4c71892688c4d9cc5e28d6837"},
	{"enwiki-2026-07-01-p40740325p45501698/vecs_gpu2.npy", 412133, "cd0f4d38cdb6fd3459d8b7b31d4f272ce4b961355be57bb334c22b2a8f806782"},
	{"enwiki-2026-07-01-p1400055p4535457/vecs_gpu0.npy", 420608, "50dff0977ae7b8ab4c07e1e344d602b53107fb60b0e47e0e0bf244a5263ff120"},
	{"enwiki-2026-07-01-p30665212p35562460/vecs_gpu2.npy", 434757, "9c160df357b91473f7cb0c1ea77b68064b1efb43baea02d8bc073246a16abf00"},
	{"enwiki-2026-07-01-p10p1400054/vecs_gpu0.npy", 445952, "cb493579c3c528fb92a44bc2f8d9b6cdfb2353cc9543272320145c1ecf415d8c"},
	{"enwiki-2026-07-01-p35562462p40740324/vecs_gpu2.npy", 450560, "ac7aeffa822e45905c7bca5210702f8e7ed3f7b359ad187d1ca7756ca1eb86cf"},
	{"enwiki-2026-07-01-p1400055p4535457/vecs_gpu1.npy", 456005, "702ba621d32e3f1e9902c5505a7df6b218d3846c80d91e1db6afb3b71061cb80"},
	{"enwiki-2026-07-01-p25200124p30665211/vecs_gpu2.npy", 476100, "a574af7aa2ec4ecb32580c6eee94c4ae5b075ae71abd8d42ad562c32a8b81e2f"},
	{"enwiki-2026-07-01-p10p1400054/vecs_gpu1.npy", 481675, "575a6589be7e22b043d1dd0a6b36768a7a27894d8ff6118dd32e71c0e8d9b17e"},
	{"enwiki-2026-07-01-p20092820p25200123/vecs_gpu2.npy", 521984, "12c51521a9cefe6be855711e28eefb1ba3cb8ef1c09234dab4a232a03eead0ee"},
	{"enwiki-2026-07-01-p14370076p20092818/vecs_gpu2.npy", 547247, "9e7a3591730386ed24d1b3dedd1d8f757df320f36b2d67c612e663656ea803a1"},
	{"enwiki-2026-07-01-p9093926p14370073/vecs_gpu2.npy", 605696, "3dbf2cd51756ae7886357758986401daf4e60fa0db9f1a5104854b2e3cba6714"},
	{"enwiki-2026-07-01-p4535458p9093924/vecs_gpu2.npy", 701696, "8eb6b86d755f8f4972a416cf6b8339fad96445297b9730124b825f89977e5943"},
	{"enwiki-2026-07-01-p1400055p4535457/vecs_gpu2.npy", 883968, "cd1b78df4d8becda37be669254f68a9b0dfd58b583428894dc44bfadef9bda60"},
	{"enwiki-2026-07-01-p10p1400054/vecs_gpu2.npy", 927744, "0fb7c6734e0d3b51c96aa69b8c55a208825241e912bb023c53cc506101ec7c56"},
}

// Supported covers full 1024D vectors and a 512D prefix, optionally
// quantized per vector. Only the Qwen source was trained for truncation.
func Supported(dim int, kind string) bool {
	return (dim == 512 || dim == 1024) && (kind == "i8" || kind == "f16")
}

// Corpus binds a versioned row order to immutable public files. Use Lookup
// so a saved study can only select a known dataset, never a URL.
type Corpus struct {
	Dataset, Revision string
	shards            []shard
}

func Lookup(id string) (Corpus, bool) {
	switch id {
	case MSMarcoID:
		return Corpus{msDataset, msRevision, msMarco}, true
	case WikiID:
		return Corpus{wikiDataset, wikiRevision, wiki}, true
	default:
		return Corpus{}, false
	}
}

func (c Corpus) MaxDocuments() int {
	rows := 0
	for _, s := range c.shards {
		rows += s.rows
	}
	return max(0, rows-2*bank)
}

func (c Corpus) required(docs int) []shard {
	if docs < 1 || docs > c.MaxDocuments() {
		return nil
	}
	rows := docs + 2*bank
	for i, s := range c.shards {
		rows -= s.rows
		if rows <= 0 {
			return c.shards[:i+1]
		}
	}
	return nil
}

// Bytes gives the total size of the required files, including held-out rows.
func (c Corpus) Bytes(docs int) int64 {
	var n int64
	for _, s := range c.required(docs) {
		n += int64(header) + int64(s.rows)*rowBytes
	}
	return n
}
