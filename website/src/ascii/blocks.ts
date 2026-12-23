// Block hashes for the text-mode art: Finney blocks #8,867,449 to #8,867,544,
// in order, as chain_getBlockHash returns them. Each block's header names the
// hash before it as its parent, so the run is one unbroken stretch of chain.
// A solid cell of a master takes the next digit of this run, so the art's
// solid shapes read as the starts of real block hashes.
import type { Master } from './types';

export const FIRST = 8_867_449;

export const hashes = [
  '0xa0f8402e1a259259e203ad0a2c2c4113337e018e7e0613cf07da8f7591cdf63a',
  '0xc5e8a81eef622e01720d6d74c983081fdd03e91919027586ef811e4ab4679c4c',
  '0xa9d406d3a79b4d134dddd08b9953d48e47c36f456967420fd5294343496517ae',
  '0x83a9aa7b46df805d38a0bb26a5f3edca1a4160b516406a7d96a49b216b51dbc9',
  '0x982890ff1ccbb36f191c146c3383cbf0c2ed495c694dce6ef1e37b08c1cb407b',
  '0xf2c562c5a46c7d3ed271970439b6e13d302f7eed3627a4f01c2ef47d973d9c00',
  '0x17b18367f77534536c14bd78e3b2338f3b683c03d86d6d190bb4fa15aa4bd724',
  '0x83e8db401add1e86e6fcffeb8990c8c13f628b27d520508b95bf0bc73f0d63e9',
  '0xf2649e6178dc9c83731a5605a846f2862e784d19bfbd20d52284100fbf69d862',
  '0x408df54ee816ad5799a69a77c30723eb6ca0fc262d62a2e0322b2de4a497544a',
  '0x69379b4c762e8ca620bd3e2a0b87ed47c03359748407f11f65deece43afe7557',
  '0x3cf8e9f9c2c9ebf645a08318cb9604de9dfb42a949fd3125149aaa489ea9cc9b',
  '0x956e0f58b0570671cfb709147f36bfa7255acedd95603622b1ae8c325180ef8d',
  '0x4b76dfd68e5cfcf2f1d36a34ae8b29d7f37f5372ed58a4d5d3ba036a7cd1ef6e',
  '0x2aa57349efcb84e4b42eaf792f678b55e59a0f64fae2b36ccb53c4fc6186e22c',
  '0x1297c3df25a718259915c5880320fe75ed80d79f6253c2ae5536213806ed82db',
  '0xaa62af94b98428433f60c3f9dd1e2b8ab4e94ac6fe11dea92794ed613fc297aa',
  '0x948807e228c62f6e02ed41c173a21a206f3d52d101241aed3f6534bd3f383dd6',
  '0x30c9e26e98707de2801fff5ec9afaba92cb0bfc762c9587507e19c2139671d4d',
  '0xd7543bf7c4edc12bd5033914071e8280777dbdbdf2b03272c24058a518d4dc9b',
  '0x3209749a04b3450bfca58b53a08d76e11cbe8753434d8e4c8add67847a646e30',
  '0xc343fe618d2e67ad5e8807de217d93edfad95b9cf8ff6946540241309b7d4203',
  '0x68e75b3d4e408d2f6683241cc858b63f806e5becdf6fcd53deb5d6ab83af9966',
  '0x62e44cf3007095d11f1112ad73ec0d24b2fee6a20a5bfc6af47e1c21dac2e44c',
  '0x888fabb5a865e50335d22aed2000d0bbfb0aa083ef44bcec9b2127ef21305e69',
  '0x02cd6ae5ef87efa8b003809a98f8805915454a28fe0da7b2fec731fd38284cb8',
  '0x43188251f864fb718e7f799c8be6762799ab8f5e07db5f7a6f53747c7329232d',
  '0x09110fce2e987d65a9766e959d4df07a619a5a9af3460848b6b5143076f4b410',
  '0x4258eac503dabd906029b109db3dbcce9754771d1eb105cbae534d844fff8571',
  '0xa797daef0b41495fa2243062d8328d271c0cc8c46cf749b8fe0a7a183c065108',
  '0x625ad52befede80b4e967bed22aef48c4b9249394bd7e044ef71795af4bb7659',
  '0x2bc2d9eace1e7020275c80b785a1a3c66aafd862d3a84d01c7330243335350bb',
  '0xe39a081d75d688315dfde74b9d910a0173c181dfa01755d3b018c461dad07edd',
  '0x34c66142853b03b39cf60e6a1572e99906897eb18a2e10bd5fc52e26d98a4ffe',
  '0x70fe108381a8cb4c7ce547b947267da9225b4acd9f186a726043adbd25b415b1',
  '0xb7920db3552ea98bf8d467e6af723b76a4e66dcad9866cf7e91ea5195adc4120',
  '0x07d836da798122b2da19ad04bd97dec5df12a814f49c280655ec98a64115a4ff',
  '0xa7e9cfd766b3ddd36a5e0240a5a285600449c129bb46cb07aeee7fb0335e65ab',
  '0xe00a32364064865e64bbc762e6f4fba1817f4195e76f7565c1249e86b476b8ac',
  '0xe6549ac678605c1a43056105f553536949ce14f8337102dd9efabd217f20e3e8',
  '0x676a178c4b482c32ff684d7103f0f98d14e0585a2f96ed453510b10a36824e43',
  '0xcd2e7665306cc667c7355642be194d24e24165a0dbbf8f15fd276fb5e0bd5a35',
  '0xccb2d19a513996252f40e0365e9b5815e7666a4bb2054bd0f77f2e6984a0a68c',
  '0xf5a8389a336a9dd3fb520e5d2431beaab9a6bbb1f41a55b640a9688ffaf2047c',
  '0xa1c2b28587dd232bb8a589e2a46dd6ae535d040e960a647dfc4a673aad9eb211',
  '0xddec19b8dd7f074c5ed9b8475a5fa4ae9e7cdfe97cb31f07aad8a761c2253a39',
  '0x890e19355d955b6c1c8395e8e582604aee1046c72d0dc2b1a263171cd624f9b8',
  '0x220e35c407f9b9cfb278c96bf08988b83f6a412da513c2b87ea897b0cc217112',
  '0x9c4703b6d411bc29411a847ea5d8936e22243ba865ff09db1603ab19cfc434b6',
  '0x85ec3b4f2fbd0bc7e0ed11b0743b9d6065b3cf20dbf8737612609494a8d81cd1',
  '0x440bf9ee8f98cacda9fed8ee6636ff284588f766c54e949e3a624c5e010535b4',
  '0xd8fabaf8f296f628614df573d52d947e575c2bff8414e9585f03229d9d80464a',
  '0xa4fa1bb6a0b1093e0db159ede333d117babdc73336117cc79ae249f2e3563bbe',
  '0x3f917c910d043ec1241a3d7770fdc1afc98dc4b8e3dd7d52d2dda27cb27d8295',
  '0xdc2ed6e503cda45116da909492ea75610f4db666116c6ac102e8cfc5cf6935e5',
  '0x6f766122eeaa559d762efc853243e5ca5564f9d91f1ce1be68b36f658e1dc64d',
  '0xd445cc0c81f730cc8165c23d71e31c40a87d9d2555771687d2ef8cd81613b288',
  '0xc78be4d898ea23e3c7f9cf5183f4922a91fa76e4e268cdc78ca8d1f15e9d1e96',
  '0x0df8216f0a6a35b4d3b85dfcebde42b91d85f121b8f86b1cbbbf96a9d2484a64',
  '0x2e373503d09b51bf676b89ed0532ecb19e230bd03389b6c7b00af3bee3c0dff8',
  '0xd040fd2cf0383d86a00b8816ca9da4585d917e0ec09b41b7d7125ad93414e5de',
  '0x2b459401a31decbe7145955c81f0d20e65a902bbf0e5c0c0a0ab354fa5cbc041',
  '0x2c4e9b8a344551af918ef3ead9a2ca54be0200c705decbb5c6b5304ab77cf281',
  '0x4bc1e9509b209d74f074a1ef86e8da0618b6c622f15d5a761809db6f3f2e26f9',
  '0x01eb0ac633c193f5b0258f6b6e8f6f0148daf4e4b2f34942b982b97d9893fc27',
  '0x907b6babdc4bbaef734a0679c430e67b7a8b6d846721f6825ba9b058d61f6608',
  '0xcfa6fd97929fab8a49c022249c8b5933f6b9c2fe9c109a87f8a001d6a6769a93',
  '0xf91015fc77e02414f468751d69da53a72998f2e80f3d9553fae293584941fe5a',
  '0x139bbab7a4f3321ba25ad08dca6515440b2664534775592fe9265c5fd8f6c68b',
  '0xb1b21480a9b0d9e8c3b70ea9fe7c88d05f2838bbf514e1d85390e42830860d75',
  '0xe87c7ce2b7ddf1f17804318b892f662853b573c75ffd8e88c71502c128316146',
  '0xaeb16239eccef5b1836dd500d299d66a6f0c020b5b60c263b3cbcb94fae67445',
  '0x55de12f09ce499b8e68498f0b4bd9264f77821ba495e2cc7bf85ee8e2d64688f',
  '0x86eb9731e3aa74fc705e230fa70fba8d9050c60e90329e7896a9ea7cdf89952a',
  '0x396c66f1236269cb2d77bf01dfe593d0c843b1b1f4af5330acf1c13658c4b5c7',
  '0x05f81d66dc97761fce366755f4249df76544761cec610d8cb8dfd4b59c636573',
  '0x6ae8353d67b6f59b2b519cbdbfd3d3c0648f01a53a697aa08bf4c4b69566a1f6',
  '0xea29ff88e76b1c6ae945fec93b6ed7a169d302d9b9d4c3f48a8952ccbe03a6c2',
  '0x4ba1c2f7af99a19e2cbb35f834415b2470709c62ae0cd182d9fd64eca79394b3',
  '0xd1d220bfadd8f5dd81cc7414aa46c6476d67e79e96ab7329013b3e473b17019f',
  '0x19f36e7d7ffc769ddfe48e3191965571f2b6094af4ccc989ef3a2a8d65d8f296',
  '0x8b0a9f162c7cb0502a94043670452669f87c4e5df791a062b66b0ae0834e016c',
  '0xd979d30699fd50702c7399b6085ce00f3d47bbfd9497a7368ff035d61be99c4d',
  '0x1141be76656b3ddfca10cc913c954ca3927636b17412d135f7ceac8d381ef9fc',
  '0xf994cd5a17bd6406d30e99dc6377b9cea78dc7466ab1ddbc5ca79e45cbcdb2a2',
  '0x025a7595ecc344aa6c8d933734a9767f339f8c48184380af08c06569cbc769fd',
  '0xef1eb97d87e018f4ceeca33ae9a86730a059fb194800ab618949bc8f8c45b488',
  '0x49b922a4ee14810ac1d11e7162cf320256aa416c43d495c106aa2514d8abbe16',
  '0x88eb79c60dfee2fb326b26fbb2c5adc81a7f7e69ccae66de2a5a983852340372',
  '0xbf0acce1efaab8b852375a783dcd823846a4fa50a3156569be9dc44c582ec127',
  '0x16f37012f23dd419cf0b0c07596b7abdfd3a7b7ef2f638a3a691d22946f2bb2d',
  '0xf8d2f4e62d58dc525399a6bb474f1ced4191a7027fa7114d9d7c522c0447e9db',
  '0x5dff6a03dee052b5d06dd3b56ee8a02e61bb4fea04dbe884c38f631c249ad24c',
  '0xb034ae3b04c010c12d03c5dbfc28f78230bcc7f454194b0028ad251c1235089c',
  '0xcd81b3b7e0351e1f738337748929b31b27149d0bd77a4d376dc40308e89b85de',
  '0xe1e2ea097ed2a41160c19c9ee57034b92e0cf3aed32360fd1220690ce1611df7',
];

/**
 * The master's characters with every solid cell set to the next digit of the
 * hashes, in reading order, from block `from`. With `shapes`, each solid
 * shape (cells joined edge to edge) starts on a block of its own, in the
 * order the shapes begin, its cells in reading order.
 */
export function hashed({ cols, rows, text, tone, from, shapes }: Master): string[] {
  const solid = (r: number, c: number) => r >= 0 && r < rows && c >= 0 && c < cols && tone[r][c] === '4';
  // A full block in ink joins a shape as a solid cell does, but takes no digit.
  const full = (r: number, c: number) => solid(r, c) || (r >= 0 && r < rows && c >= 0 && c < cols && [...text[r]][c] === '█');
  const cells: number[][] = [];
  const taken = new Set<number>();
  for (let r = 0; r < rows; r++)
    for (let c = 0; c < cols; c++) {
      if (!solid(r, c) || taken.has(r * cols + c)) continue;
      if (!shapes) {
        cells[0] ??= [];
        cells[0].push(r * cols + c);
        continue;
      }
      // A shape: every solid cell reached edge to edge from this one, through
      // solid cells and full blocks.
      const shape: number[] = [];
      const queue = [r * cols + c];
      taken.add(r * cols + c);
      while (queue.length) {
        const i = queue.pop()!;
        if (solid(Math.floor(i / cols), i % cols)) shape.push(i);
        const [y, x] = [Math.floor(i / cols), i % cols];
        for (const [dy, dx] of [[0, 1], [1, 0], [0, -1], [-1, 0]]) {
          const j = (y + dy) * cols + x + dx;
          if (full(y + dy, x + dx) && !taken.has(j)) {
            taken.add(j);
            queue.push(j);
          }
        }
      }
      cells.push(shape.sort((a, b) => a - b));
    }
  const out = text.map((line) => [...line]);
  let block = from - FIRST;
  for (const shape of cells) {
    const digits = hashes.slice(block, block + Math.ceil(shape.length / 64)).map((h) => h.slice(2)).join('');
    if (block < 0 || digits.length < shape.length)
      throw new Error(`a master from block #${from} needs more block hashes than the run from #${FIRST} holds`);
    shape.forEach((i, k) => (out[Math.floor(i / cols)][i % cols] = digits[k]));
    block += Math.ceil(shape.length / 64);
  }
  return out.map((line) => line.join(''));
}
