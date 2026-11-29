using UnityEngine;
using System.Collections.Generic;

public class CapsuleManager : MonoBehaviour
{
    [Header("Prefab")]
    public GameObject capsulePrefab;

    [Header("Spawn Area & Ramp-Up")]
    public float spawnRangeX = 50f;
    public float spawnRangeZ = 50f;
    public float spawnHeight = 1f;
    public float maxSpawnsPerSecond = 20f; // Prevents Frame-1 UDP handshake flood
    public static bool headlessMode = true;        // Automatically disables MeshRenderer & Collider for benchmarks

    private List<GameObject> activeCapsules = new List<GameObject>();
    private Stack<GameObject> capsulePool = new Stack<GameObject>();

    private int desiredCount = 0;
    private float spawnAccumulator = 0f;

    public int ActiveCount => activeCapsules.Count;

    public void SetCapsuleCount(int targetCount)
    {
        desiredCount = Mathf.Max(0, targetCount);

        // Despawning can happen immediately
        while (activeCapsules.Count > desiredCount)
        {
            RemoveCapsule();
        }
    }

    void Update()
    {
        if (activeCapsules.Count < desiredCount)
        {
            spawnAccumulator += maxSpawnsPerSecond * Time.deltaTime;
            while (spawnAccumulator >= 1f && activeCapsules.Count < desiredCount)
            {
                SpawnCapsule();
                spawnAccumulator -= 1f;
            }
        }
    }

    private void SpawnCapsule()
    {
        GameObject capsule = (capsulePool.Count > 0)
            ? capsulePool.Pop()
            : Instantiate(capsulePrefab, transform);

        // Toggle local rendering & physics for high-scale headless sweeps
        if (capsule.TryGetComponent<MeshRenderer>(out var mr)) mr.enabled = !headlessMode;
        if (capsule.TryGetComponent<Collider>(out var col)) col.enabled = !headlessMode;

        if (capsule.TryGetComponent<MeshClient>(out var client))
            client.isHeadlessBot = true;

        float x = Random.Range(-spawnRangeX, spawnRangeX);
        float z = Random.Range(-spawnRangeZ, spawnRangeZ);
        capsule.transform.position = new Vector3(x, spawnHeight, z);
        capsule.transform.rotation = Quaternion.identity;
        capsule.SetActive(true);

        activeCapsules.Add(capsule);
    }

    private void RemoveCapsule()
    {
        int lastIndex = activeCapsules.Count - 1;
        GameObject capsule = activeCapsules[lastIndex];
        activeCapsules.RemoveAt(lastIndex);

        capsule.SetActive(false);
        capsulePool.Push(capsule);
    }
}
