import { useQuery } from "@tanstack/react-query";
import { getApi } from "./api";

export function useApiQuery<T>(key: readonly unknown[], path: string, enabled = true) {
  return useQuery({
    queryKey: key,
    queryFn: () => getApi<T>(path),
    enabled,
    staleTime: 30_000,
    refetchOnWindowFocus: true,
  });
}
