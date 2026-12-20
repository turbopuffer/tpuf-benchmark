package vectorpack

const (
	MSMarcoID  = "msmarco-cohere-v1"
	msDataset  = "CohereLabs/msmarco-v2.1-embed-english-v3"
	msRevision = "e78737fe92ac1b783211b705c12207ca75fcc9b7"
)

// Cohere Embed English v3 passage embeddings (Apache-2.0). Only .npy
// files are used. No passage text, query logs, or relevance labels.
// Entries follow the numbered files at msRevision. Row counts exclude
// the 128-byte NumPy header. Hashes are Hugging Face LFS SHA-256s.
var msMarco = []shard{
	{"passages_npy/msmarco_v2.1_doc_segmented_00.npy", 1760180, "9c68e79b7bd10ff7a45271764450521b11ee7b3f3743f2b1504c4c5b9288cf54"},
	{"passages_npy/msmarco_v2.1_doc_segmented_01.npy", 1990717, "fd7e38c5686a0fea877aa720c74546bde44068ff5ed47991c0eec326c9e1f543"},
	{"passages_npy/msmarco_v2.1_doc_segmented_02.npy", 1898129, "56d893c98ab59abdf65e4429dd0d5291e255f6c97a45c66243551c657f18259e"},
	{"passages_npy/msmarco_v2.1_doc_segmented_03.npy", 1985453, "bccc1f79569cf480bf7e6242ae3cea73bacae1ca7a97561431af57ded46d9f53"},
	{"passages_npy/msmarco_v2.1_doc_segmented_04.npy", 1877389, "61f16c1761023c22c49716dda1444028d83fa67ac5f95136209167841cd9cfb4"},
	{"passages_npy/msmarco_v2.1_doc_segmented_05.npy", 1864695, "96294d8f4c8f52181a46bd3d25b0a4e8c9d49dfb6f42bcbb4e541fd3ce86a7a3"},
	{"passages_npy/msmarco_v2.1_doc_segmented_06.npy", 1724469, "658ad95b0fa360640543efa2c7e902f3d68b34275d8a762acc4b46106a8067f8"},
	{"passages_npy/msmarco_v2.1_doc_segmented_07.npy", 1698381, "76149c7ce7436c001788c9fe3c32bfd0c11d8f900776c99934919e870678e563"},
	{"passages_npy/msmarco_v2.1_doc_segmented_08.npy", 1751190, "dcdba400202e9eaaa285da8e0939dd4d0c2b7505e4c68b44f46e1c5aed5b171f"},
	{"passages_npy/msmarco_v2.1_doc_segmented_09.npy", 1829962, "10a9a5dfe4db1822a60d5079a7bc571a3b1a012173b6d88d1c210de91d1c2fcc"},
	{"passages_npy/msmarco_v2.1_doc_segmented_10.npy", 1560280, "88de765acb7a55a6759419442aa1d9b33faa51e8fd8ec9bbe7d83ddba25900c4"},
	{"passages_npy/msmarco_v2.1_doc_segmented_11.npy", 1806055, "4a0524387acfe7122709366e9e34a5b4c3f0e521c3a4122bd2f3989815a2829c"},
	{"passages_npy/msmarco_v2.1_doc_segmented_12.npy", 2171868, "cfb05d655518de8cb745ffc3b29cb18f7e0dc30a761caf29a6946b5d1f319603"},
	{"passages_npy/msmarco_v2.1_doc_segmented_13.npy", 1977397, "3f551d575a654a3ca5c949eff647608317cc1e2fff4296d54ea1b6cb816210ab"},
	{"passages_npy/msmarco_v2.1_doc_segmented_14.npy", 1947614, "fe0317f831786b096481e39cb83ce31a9232f718753f9ba655ead68c0948fb26"},
	{"passages_npy/msmarco_v2.1_doc_segmented_15.npy", 2035249, "dd9d53a2771aba0e6ff3469b47127a3ee8260b0d78651292951dc366620c0549"},
	{"passages_npy/msmarco_v2.1_doc_segmented_16.npy", 2355080, "2bf4a8bf9d20d8cf12b046a75130e949bde3fd95fca81d3037e195a4e9d3b251"},
	{"passages_npy/msmarco_v2.1_doc_segmented_17.npy", 2381164, "d429ada1ec12333a7a6e4a614907f43e7f01cb82bf1f041ef49b922e29134b87"},
	{"passages_npy/msmarco_v2.1_doc_segmented_18.npy", 2351653, "2b338c05ee7e22d0e7c89dd90977d36ea843d69136631a3a482b0c11277e8e51"},
	{"passages_npy/msmarco_v2.1_doc_segmented_19.npy", 2025028, "2dc5fa53dba4ddbc58d76685ae9e491dbbf9250cd425f1739735d7e45f14bd41"},
	{"passages_npy/msmarco_v2.1_doc_segmented_20.npy", 2041873, "3b2cdf0c05359114242bb9f3c0353e437e966ef79e354d98eff2b7358d6a0073"},
	{"passages_npy/msmarco_v2.1_doc_segmented_21.npy", 1887011, "566c07918fbd417fdff58d5db831aa0d85cf3da8dbd637dbe5d82c61895b13cf"},
	{"passages_npy/msmarco_v2.1_doc_segmented_22.npy", 2027447, "bf36d90977837ba27cc12ded30c6a5c1bb9ad01e5b3e7de33652b4904081ea79"},
	{"passages_npy/msmarco_v2.1_doc_segmented_23.npy", 2023731, "862fe9ad47b4c953c6b1d2923a7fbb1f3dba8e5f7c873d6a2f53c62212748a2f"},
	{"passages_npy/msmarco_v2.1_doc_segmented_24.npy", 1990923, "0eb24c6883ddc27a417d5a7022d091b00e170ed52e18e50ba2f3d8e4d75b427b"},
	{"passages_npy/msmarco_v2.1_doc_segmented_25.npy", 1921728, "a5960b8c60d05c2d2d27c81ef8913ba0588e86fc7367f13e84018b2f8657e5a4"},
	{"passages_npy/msmarco_v2.1_doc_segmented_26.npy", 1810779, "99d595ada42d5ac1b1be2920c04c48a5cfb7fdf4407141b410f114b75b852a03"},
	{"passages_npy/msmarco_v2.1_doc_segmented_27.npy", 1951689, "83c351db153c07a5be76b352775a3a14311dadc5fcb0f35f89d891cb3f28499b"},
	{"passages_npy/msmarco_v2.1_doc_segmented_28.npy", 1992652, "58cbbe57c9f890ba9787fa1e30825655223a5c362d677b7f0f1d47d645311df9"},
	{"passages_npy/msmarco_v2.1_doc_segmented_29.npy", 1978496, "fe85b7b9370659b2013a379e376231f91267f2d39aea2e8d7cf95e325683e52f"},
	{"passages_npy/msmarco_v2.1_doc_segmented_30.npy", 2174400, "7298a573fb6f6bffb1b418403461256b6654664271e0c38340f0d6f2ba8c7e2e"},
	{"passages_npy/msmarco_v2.1_doc_segmented_31.npy", 1957601, "94315b220e2f9742d3bfeaf7c0fa8f10feb19e85484b5dd1f257e9d64e749a1c"},
	{"passages_npy/msmarco_v2.1_doc_segmented_32.npy", 1845862, "a729a665079c80a82d944ef6d5331d60f985ac400e8749b07aa3ff9d53e8bd03"},
	{"passages_npy/msmarco_v2.1_doc_segmented_33.npy", 1711045, "96e100dbcf9371bf197727c4db8b627f52745d991cf35516298ce33acdcec16c"},
	{"passages_npy/msmarco_v2.1_doc_segmented_34.npy", 1853902, "fac69c6df31c3a1d9f0f0b9b5eb5e95177b6b8448def0b63b80c1c0d30c406b3"},
	{"passages_npy/msmarco_v2.1_doc_segmented_35.npy", 1828251, "02f31f539158a0aa775e518efbf1c7144ceb985b2ded34f03a7c745405dd587e"},
	{"passages_npy/msmarco_v2.1_doc_segmented_36.npy", 1816369, "1ff8f0a8f019efa52e5d785dcc163b3ec8574084ca386c06e1f1d01c6f102780"},
	{"passages_npy/msmarco_v2.1_doc_segmented_37.npy", 1760938, "4b1ae228f1d321fde2c66ed8be0a3038774d6a74a2248774da0a8e1457e63214"},
	{"passages_npy/msmarco_v2.1_doc_segmented_38.npy", 1815581, "2875d80f71a2d2786cb3e3ead057142da65efc8658a3bfca49ada9daa9aa5f16"},
	{"passages_npy/msmarco_v2.1_doc_segmented_39.npy", 1777853, "9ae904532a0c315b1bcf0acc1214a67d3bb6f21980be11a84965f5e97cb85329"},
	{"passages_npy/msmarco_v2.1_doc_segmented_40.npy", 1857031, "0b2c962e015574d4924d5a559c6e8af3e099432df487ce2f5067e250158b7623"},
	{"passages_npy/msmarco_v2.1_doc_segmented_41.npy", 1949182, "a969eda6ff47420867a7f175d4beaf629ca191e9933c0b90c47d41d4d923be7f"},
	{"passages_npy/msmarco_v2.1_doc_segmented_42.npy", 1958016, "99584453a97fcf7dc63a01b3ae08e006121188e6a2f0c16de56737788298790c"},
	{"passages_npy/msmarco_v2.1_doc_segmented_43.npy", 1689551, "b7ba12ebdde37d1e2f727f9cd566bf6806bd96a69f7985f9284a40bf934a229c"},
	{"passages_npy/msmarco_v2.1_doc_segmented_44.npy", 1860963, "95ca7b35ce99f513aeadc8764768d6b14ad97ad2d7f05b42e51e245518f342b2"},
	{"passages_npy/msmarco_v2.1_doc_segmented_45.npy", 1707348, "651e713f09514eb3629a99bf1f2c1d48934710d30a4bd795839bcd1ee17b9a2d"},
	{"passages_npy/msmarco_v2.1_doc_segmented_46.npy", 1530157, "3297b1994ddaa63c4191aa7e79a62cb9032a3ff297cd8a66923f63ef6eb35c9f"},
	{"passages_npy/msmarco_v2.1_doc_segmented_47.npy", 1689572, "03afad6b08c96681db85ab87cd299b85e98de7cee41a420e1486b75088b92915"},
	{"passages_npy/msmarco_v2.1_doc_segmented_48.npy", 1888191, "059043b1cba4c42ab2efe21c5ccbe3a0761ca60013a097ff8abe5792915a92eb"},
	{"passages_npy/msmarco_v2.1_doc_segmented_49.npy", 1830772, "baf5b825ab2212c38edc8d312520942ca56b35af297f1f07447d5856d32e3aa4"},
	{"passages_npy/msmarco_v2.1_doc_segmented_50.npy", 2422830, "2771675ac5e5a234d678cc3602e4c85520cd753d6c4c5ba7b39c80b481e388e7"},
	{"passages_npy/msmarco_v2.1_doc_segmented_51.npy", 1883345, "c7094b6357a873bc3d377933056c11ccc2939930d71858fae214942dfbfab14a"},
	{"passages_npy/msmarco_v2.1_doc_segmented_52.npy", 1846401, "2715a1fef598c00282ef3ffcce90a371c8a05997f0ce008d32fc608ec8f887a9"},
	{"passages_npy/msmarco_v2.1_doc_segmented_53.npy", 1789963, "ac10b3a43f5ce76015479b8175d931b269c81e9293e459636122e72cf354b990"},
	{"passages_npy/msmarco_v2.1_doc_segmented_54.npy", 2194156, "845cd2301eb98f4b3a60c34a5e07963ebed64cf1efa8c84dc4ac0f1d93050c8b"},
	{"passages_npy/msmarco_v2.1_doc_segmented_55.npy", 1816346, "4586d8f28ca075fe621d5414311af02984bdf9d8828e7534e63f1dd748e8a8b6"},
	{"passages_npy/msmarco_v2.1_doc_segmented_56.npy", 1799711, "e04273d81263a40effff77bcf17f97175543406a36829e7c76ccbfd30122ce56"},
	{"passages_npy/msmarco_v2.1_doc_segmented_57.npy", 1699498, "77e642e310372c6bf0a47884bfb8cbc5f999b3c8cfee6605c1aa0c7a0699489c"},
	{"passages_npy/msmarco_v2.1_doc_segmented_58.npy", 1784287, "c6f31b8bfa4573626099b03490399d6f914282264f727954f9c714e9c62a8347"},
	{"passages_npy/msmarco_v2.1_doc_segmented_59.npy", 1163346, "58dfa24acd60953fa5c8909f16f574572b8bf7e77561ad86921e7eff7461daee"},
}

// The passages are URL-sorted. Spread held-out examples over the first
// million rows instead of taking a contiguous range of related passages.
// Reserve one row per block for queries and keep document reads sequential.
// This permutation stays inside shard zero, including on small replays.
func msMarcoRow(row int) int {
	const block = 64
	const heldOut = 2 * bank
	switch {
	case row < heldOut:
		// An odd multiplier permutes the power-of-two bank without collisions.
		return (row * 509 % heldOut) * block
	case row < heldOut*block:
		doc := row - heldOut
		return doc + 1 + doc/(block-1)
	default:
		return row
	}
}
